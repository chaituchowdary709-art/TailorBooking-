"""TailorBooking - Cloud-Based Tailoring Appointment, Measurement,
Order Tracking, and Delivery Scheduling Application.

Single-file Flask backend integrating Amazon DynamoDB and Amazon SNS
via Boto3 using IAM Instance Profile credentials on Amazon EC2.
"""

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import wraps
import hmac
import json
import logging
import os
import re
import secrets
import uuid

import boto3
from botocore.exceptions import BotoCoreError, ClientError
import click
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash, generate_password_hash

# Load environment variables from .env if present (useful for local/EC2 setups).
# Under systemd, EnvironmentFile also injects variables directly.
load_dotenv()

# ---------------------------------------------------------------------------
# Logging Configuration (never log passwords, secrets, or sensitive PII)
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("tailorbooking")

# ---------------------------------------------------------------------------
# Flask App & Security Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__)

_secret_key = os.getenv("FLASK_SECRET_KEY", "").strip()
if not _secret_key:
    # Generate an ephemeral key only for local dev startup; production/EC2
    # deployments must set FLASK_SECRET_KEY in .env so sessions persist across workers.
    _secret_key = secrets.token_hex(32)
    logger.warning(
        "FLASK_SECRET_KEY is not set; using an ephemeral key. "
        "Set FLASK_SECRET_KEY in .env before running multiple Gunicorn workers."
    )

app.config["SECRET_KEY"] = _secret_key
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = (
    os.getenv("SESSION_COOKIE_SECURE", "false").lower() == "true"
)
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(hours=8)

# Support reverse proxy headers (e.g., Nginx -> Gunicorn) when enabled.
if os.getenv("USE_PROXY_FIX", "false").lower() == "true":
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)

# ---------------------------------------------------------------------------
# AWS Configuration & Boto3 Clients (uses IAM Instance Profile on EC2)
# ---------------------------------------------------------------------------
AWS_REGION = os.getenv("AWS_REGION", "us-east-1").strip() or "us-east-1"
USERS_TABLE_NAME = os.getenv("DYNAMODB_USERS_TABLE", "TailorBooking_Users")
TAILORS_TABLE_NAME = os.getenv("DYNAMODB_TAILORS_TABLE", "TailorBooking_TailorProfiles")
MEASUREMENTS_TABLE_NAME = os.getenv(
    "DYNAMODB_MEASUREMENTS_TABLE", "TailorBooking_Measurements"
)
ORDERS_TABLE_NAME = os.getenv("DYNAMODB_ORDERS_TABLE", "TailorBooking_Orders")
FEEDBACK_TABLE_NAME = os.getenv(
    "DYNAMODB_FEEDBACK_TABLE", "TailorBooking_FeedbackEscalations"
)
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()

dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
dynamodb_client = boto3.client("dynamodb", region_name=AWS_REGION)
sns_client = boto3.client("sns", region_name=AWS_REGION)

users_table = dynamodb_resource.Table(USERS_TABLE_NAME)
tailors_table = dynamodb_resource.Table(TAILORS_TABLE_NAME)
measurements_table = dynamodb_resource.Table(MEASUREMENTS_TABLE_NAME)
orders_table = dynamodb_resource.Table(ORDERS_TABLE_NAME)
feedback_table = dynamodb_resource.Table(FEEDBACK_TABLE_NAME)

# ---------------------------------------------------------------------------
# Domain Constants
# ---------------------------------------------------------------------------
VALID_ROLES = ("customer", "tailor", "admin")
SERVICE_TYPES = (
    "Custom Stitching",
    "Alteration",
    "Bridal & Formal Wear",
    "Suit & Blazer Tailoring",
    "Uniform & Bulk Stitching",
)
FIT_PREFERENCES = ("Slim", "Regular", "Relaxed")
ORDER_STATUSES = (
    "Pending Assignment",
    "Assigned",
    "Measurements Verified",
    "Cutting",
    "Stitching",
    "Quality Check",
    "Ready for Delivery",
    "Delivered",
    "Cancelled",
)
TAILOR_PROGRESS_STATUSES = (
    "Assigned",
    "Measurements Verified",
    "Cutting",
    "Stitching",
    "Quality Check",
    "Ready for Delivery",
    "Delivered",
)
ESCALATION_STATUSES = ("Open", "In Review", "Resolved")

EMAIL_REGEX = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
DATE_REGEX = re.compile(r"^\d{4}-\d{2}-\d{2}$")


# ---------------------------------------------------------------------------
# Utility Helpers
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def today_iso() -> str:
    """Return current UTC date as YYYY-MM-DD."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def generate_order_id() -> str:
    """Generate a readable unique order identifier."""
    date_part = datetime.now(timezone.utc).strftime("%Y%m%d")
    rand_part = secrets.token_hex(3).upper()
    return f"TB-{date_part}-{rand_part}"


def parse_decimal(value: str, field_label: str, min_val: float, max_val: float) -> Decimal:
    """Parse and validate a numeric measurement field as Decimal for DynamoDB."""
    raw = (value or "").strip()
    if not raw:
        raise ValueError(f"{field_label} is required.")
    try:
        dec = Decimal(raw)
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"{field_label} must be a valid number.") from exc
    if dec < Decimal(str(min_val)) or dec > Decimal(str(max_val)):
        raise ValueError(
            f"{field_label} must be between {min_val} and {max_val}."
        )
    return dec.quantize(Decimal("0.1"))


def validate_date_string(value: str, field_label: str) -> str:
    """Validate YYYY-MM-DD date string."""
    raw = (value or "").strip()
    if not DATE_REGEX.match(raw):
        raise ValueError(f"{field_label} must use YYYY-MM-DD format.")
    try:
        datetime.strptime(raw, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError(f"{field_label} is not a valid calendar date.") from exc
    return raw


def query_all(table, **kwargs) -> list[dict]:
    """Execute a DynamoDB Query with full pagination handling."""
    items: list[dict] = []
    response = table.query(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        response = table.query(**kwargs)
        items.extend(response.get("Items", []))
    return items


def scan_all(table, **kwargs) -> list[dict]:
    """Execute a DynamoDB Scan with full pagination handling."""
    items: list[dict] = []
    response = table.scan(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        response = table.scan(**kwargs)
        items.extend(response.get("Items", []))
    return items


def get_user_by_email(email: str) -> dict | None:
    """Look up a user record via the EmailIndex GSI."""
    resp = users_table.query(
        IndexName="EmailIndex",
        KeyConditionExpression="email = :email",
        ExpressionAttributeValues={":email": email.lower().strip()},
        Limit=1,
    )
    items = resp.get("Items", [])
    return items[0] if items else None


def get_user_by_id(user_id: str) -> dict | None:
    """Fetch a user item by primary key."""
    resp = users_table.get_item(Key={"user_id": user_id})
    return resp.get("Item")


def get_tailor_profile(tailor_id: str) -> dict | None:
    """Fetch a tailor profile by tailor_id."""
    resp = tailors_table.get_item(Key={"tailor_id": tailor_id})
    return resp.get("Item")


def get_approved_tailors() -> list[dict]:
    """Return all tailors approved by an administrator."""
    return query_all(
        tailors_table,
        IndexName="ApprovalStatusIndex",
        KeyConditionExpression="approval_status = :status",
        ExpressionAttributeValues={":status": "Approved"},
    )


def create_user_record(
    *,
    email: str,
    full_name: str,
    phone: str,
    password: str,
    role: str,
    tailor_details: dict | None = None,
) -> str:
    """Create a user atomically using a DynamoDB transaction to enforce unique email."""
    normalized_email = email.lower().strip()
    user_id = str(uuid.uuid4())
    now = utc_now_iso()
    password_hash = generate_password_hash(password)

    # Sentinel record enforces email uniqueness atomically in DynamoDB.
    sentinel_key = f"EMAIL#{normalized_email}"
    transact_items = [
        {
            "Put": {
                "TableName": USERS_TABLE_NAME,
                "Item": {
                    "user_id": {"S": sentinel_key},
                    "record_kind": {"S": "email_lock"},
                    "owner_user_id": {"S": user_id},
                    "created_at": {"S": now},
                },
                "ConditionExpression": "attribute_not_exists(user_id)",
            }
        },
        {
            "Put": {
                "TableName": USERS_TABLE_NAME,
                "Item": {
                    "user_id": {"S": user_id},
                    "email": {"S": normalized_email},
                    "full_name": {"S": full_name.strip()},
                    "phone": {"S": phone.strip()},
                    "password_hash": {"S": password_hash},
                    "role": {"S": role},
                    "is_active": {"BOOL": True},
                    "created_at": {"S": now},
                },
                "ConditionExpression": "attribute_not_exists(user_id)",
            }
        },
    ]

    if role == "tailor" and tailor_details is not None:
        transact_items.append(
            {
                "Put": {
                    "TableName": TAILORS_TABLE_NAME,
                    "Item": {
                        "tailor_id": {"S": user_id},
                        "full_name": {"S": full_name.strip()},
                        "email": {"S": normalized_email},
                        "specialty": {"S": tailor_details["specialty"]},
                        "experience_years": {
                            "N": str(tailor_details["experience_years"])
                        },
                        "shop_location": {"S": tailor_details["shop_location"]},
                        "bio": {"S": tailor_details["bio"]},
                        "approval_status": {"S": "Pending"},
                        "approved_by": {"S": ""},
                        "created_at": {"S": now},
                        "updated_at": {"S": now},
                    },
                    "ConditionExpression": "attribute_not_exists(tailor_id)",
                }
            }
        )

    dynamodb_client.transact_write_items(TransactItems=transact_items)
    logger.info("Created %s account user_id=%s", role, user_id)
    return user_id


def publish_booking_notification(order: dict, customer_email: str, event_type: str) -> tuple[str, str]:
    """Publish a minimal, non-PII booking notification to Amazon SNS.

    Returns (status_label, message_id). Never claims inbox delivery; only
    reports whether SNS accepted the publish API call.
    """
    if not SNS_TOPIC_ARN:
        logger.info(
            "SNS notification skipped for order_id=%s (SNS_TOPIC_ARN not configured).",
            order["order_id"],
        )
        return "Skipped (SNS_TOPIC_ARN not configured)", ""

    subject = f"TailorBooking {event_type}: {order['order_id']}"[:100]
    # Avoid broadcasting sensitive PII (street address, phone, measurements) on shared topics.
    message_lines = [
        f"TailorBooking Notification ({event_type})",
        "----------------------------------------",
        f"Order ID:         {order['order_id']}",
        f"Service Type:     {order['service_type']}",
        f"Garment:          {order['garment_type']}",
        f"Current Status:   {order['status']}",
        f"Appointment Date: {order['appointment_date']}",
        f"Pickup Date:      {order['pickup_date']}",
        f"Delivery Date:    {order['delivery_date']}",
        f"Assigned Tailor:  {order.get('tailor_name') or 'Pending Assignment'}",
        "",
        "Please sign in to TailorBooking to view full details, measurements, and updates.",
    ]

    try:
        response = sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject,
            Message="\n".join(message_lines),
            MessageAttributes={
                "recipient_email": {
                    "DataType": "String",
                    "StringValue": customer_email,
                },
                "event_type": {
                    "DataType": "String",
                    "StringValue": event_type,
                },
            },
        )
        message_id = response.get("MessageId", "")
        logger.info(
            "Published SNS event=%s for order_id=%s message_id=%s",
            event_type,
            order["order_id"],
            message_id,
        )
        return "Accepted by SNS (Requires Confirmed Subscription)", message_id
    except (ClientError, BotoCoreError) as exc:
        logger.error(
            "SNS publish failed for order_id=%s: %s",
            order["order_id"],
            str(exc),
        )
        return "SNS Publish Failed (Check IAM/Topic Config)", ""


# ---------------------------------------------------------------------------
# CSRF Protection & Auth Decorators
# ---------------------------------------------------------------------------
def get_csrf_token() -> str:
    """Retrieve or create a per-session CSRF token."""
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_hex(32)
        session["_csrf_token"] = token
    return token


@app.context_processor
def inject_template_globals() -> dict:
    """Expose CSRF token and current user session metadata to all templates."""
    return {
        "csrf_token": get_csrf_token,
        "current_user": {
            "user_id": session.get("user_id"),
            "full_name": session.get("full_name"),
            "email": session.get("email"),
            "role": session.get("role"),
        },
        "sns_configured": bool(SNS_TOPIC_ARN),
        "aws_region": AWS_REGION,
    }


@app.before_request
def verify_csrf_on_post():
    """Validate CSRF tokens on all POST requests."""
    if request.method == "POST":
        expected = session.get("_csrf_token", "")
        submitted = request.form.get("csrf_token", "")
        if not expected or not submitted or not hmac.compare_digest(expected, submitted):
            logger.warning("CSRF validation failed on path=%s", request.path)
            abort(400, description="Invalid or missing CSRF token. Please refresh and try again.")


def login_required(role: str | tuple[str, ...] | None = None):
    """Require an authenticated user and optional role authorization."""

    def decorator(view_func):
        @wraps(view_func)
        def wrapped(*args, **kwargs):
            user_id = session.get("user_id")
            user_role = session.get("role")
            if not user_id or not user_role:
                flash("Please sign in to access that page.", "warning")
                return redirect(url_for("login"))
            if role is not None:
                allowed = (role,) if isinstance(role, str) else role
                if user_role not in allowed:
                    logger.warning(
                        "Unauthorized role=%s attempted %s", user_role, request.path
                    )
                    abort(403, description="You do not have permission to access this resource.")
            return view_func(*args, **kwargs)

        return wrapped

    return decorator


def dashboard_url_for_role(role: str) -> str:
    """Return the appropriate dashboard route for a role."""
    if role == "customer":
        return url_for("customer_dashboard")
    if role == "tailor":
        return url_for("tailor_dashboard")
    if role == "admin":
        return url_for("admin_dashboard")
    return url_for("index")


# ---------------------------------------------------------------------------
# Public & Authentication Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    """Render the public home page."""
    return render_template("index.html")


@app.route("/health")
def health():
    """Lightweight health check endpoint for EC2/monitoring verification."""
    return jsonify(
        {
            "status": "ok",
            "service": "TailorBooking",
            "aws_region": AWS_REGION,
            "sns_configured": bool(SNS_TOPIC_ARN),
        }
    )


@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new Customer or Tailor account."""
    if session.get("user_id"):
        return redirect(dashboard_url_for_role(session.get("role", "")))

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").lower().strip()
        phone = request.form.get("phone", "").strip()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")
        role = request.form.get("role", "customer").strip()

        # Public registration only allows customer or tailor; admins are created via CLI.
        if role not in ("customer", "tailor"):
            flash("Invalid account role selected.", "danger")
            return render_template("register.html"), 400

        if len(full_name) < 2 or len(full_name) > 100:
            flash("Full name must be between 2 and 100 characters.", "danger")
            return render_template("register.html"), 400

        if not EMAIL_REGEX.match(email):
            flash("Please provide a valid email address.", "danger")
            return render_template("register.html"), 400

        if len(phone) < 7 or len(phone) > 20:
            flash("Please provide a valid phone number (7-20 characters).", "danger")
            return render_template("register.html"), 400

        if len(password) < 8:
            flash("Password must be at least 8 characters long.", "danger")
            return render_template("register.html"), 400

        if password != confirm_password:
            flash("Passwords do not match.", "danger")
            return render_template("register.html"), 400

        tailor_details = None
        if role == "tailor":
            specialty = request.form.get("specialty", "").strip()
            exp_raw = request.form.get("experience_years", "").strip()
            shop_location = request.form.get("shop_location", "").strip()
            bio = request.form.get("bio", "").strip()

            if not specialty or not shop_location:
                flash(
                    "Tailors must provide a specialty and shop location.", "danger"
                )
                return render_template("register.html"), 400

            try:
                exp_years = int(exp_raw)
                if exp_years < 0 or exp_years > 70:
                    raise ValueError
            except ValueError:
                flash("Experience years must be a whole number from 0 to 70.", "danger")
                return render_template("register.html"), 400

            tailor_details = {
                "specialty": specialty[:120],
                "experience_years": exp_years,
                "shop_location": shop_location[:150],
                "bio": bio[:500],
            }

        try:
            create_user_record(
                email=email,
                full_name=full_name,
                phone=phone,
                password=password,
                role=role,
                tailor_details=tailor_details,
            )
        except ClientError as exc:
            err_code = exc.response.get("Error", {}).get("Code", "")
            if err_code == "TransactionCanceledException":
                flash("An account with that email already exists.", "warning")
                return render_template("register.html"), 409
            logger.error("DynamoDB registration error: %s", err_code)
            flash("Unable to create account due to a database error.", "danger")
            return render_template("register.html"), 500
        except BotoCoreError as exc:
            logger.error("AWS connection error during registration: %s", str(exc))
            flash("Unable to reach AWS DynamoDB. Check EC2 IAM role and network.", "danger")
            return render_template("register.html"), 500

        if role == "tailor":
            flash(
                "Tailor account created! An administrator must approve your profile before you receive orders.",
                "success",
            )
        else:
            flash("Registration successful! Please sign in.", "success")
        return redirect(url_for("login"))

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate an existing customer, tailor, or administrator."""
    if session.get("user_id"):
        return redirect(dashboard_url_for_role(session.get("role", "")))

    if request.method == "POST":
        email = request.form.get("email", "").lower().strip()
        password = request.form.get("password", "")

        if not email or not password:
            flash("Email and password are required.", "danger")
            return render_template("login.html"), 400

        try:
            user = get_user_by_email(email)
        except (ClientError, BotoCoreError) as exc:
            logger.error("DynamoDB login error: %s", str(exc))
            flash("Authentication service temporarily unavailable.", "danger")
            return render_template("login.html"), 500

        if not user or not check_password_hash(user.get("password_hash", ""), password):
            flash("Invalid email or password.", "danger")
            return render_template("login.html"), 401

        if not user.get("is_active", True):
            flash("This account has been deactivated.", "danger")
            return render_template("login.html"), 403

        # Regenerate session state cleanly on login.
        session.clear()
        session.permanent = True
        session["user_id"] = user["user_id"]
        session["full_name"] = user["full_name"]
        session["email"] = user["email"]
        session["role"] = user["role"]
        session["_csrf_token"] = secrets.token_hex(32)

        logger.info("User signed in user_id=%s role=%s", user["user_id"], user["role"])
        flash(f"Welcome back, {user['full_name']}!", "success")
        return redirect(dashboard_url_for_role(user["role"]))

    return render_template("login.html")


@app.route("/logout", methods=["POST"])
@login_required()
def logout():
    """Clear session and sign out."""
    user_id = session.get("user_id")
    session.clear()
    logger.info("User signed out user_id=%s", user_id)
    flash("You have been signed out.", "info")
    return redirect(url_for("login"))


# ---------------------------------------------------------------------------
# Customer Routes
# ---------------------------------------------------------------------------
@app.route("/customer/dashboard")
@login_required("customer")
def customer_dashboard():
    """Render the customer dashboard with bookings, measurements summary, and tickets."""
    customer_id = session["user_id"]
    try:
        orders = query_all(
            orders_table,
            IndexName="CustomerOrdersIndex",
            KeyConditionExpression="customer_id = :cid",
            ExpressionAttributeValues={":cid": customer_id},
            ScanIndexForward=False,
        )
        measurement = measurements_table.get_item(
            Key={"customer_id": customer_id}
        ).get("Item")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error loading customer dashboard: %s", str(exc))
        flash("Could not load dashboard data from DynamoDB.", "danger")
        orders = []
        measurement = None

    active_count = sum(
        1 for o in orders if o.get("status") not in ("Delivered", "Cancelled")
    )
    delivered_count = sum(1 for o in orders if o.get("status") == "Delivered")

    return render_template(
        "customer_dashboard.html",
        orders=orders,
        measurement=measurement,
        active_count=active_count,
        delivered_count=delivered_count,
    )


@app.route("/customer/measurements", methods=["GET", "POST"])
@login_required("customer")
def customer_measurements():
    """View and update customer body measurements."""
    customer_id = session["user_id"]

    if request.method == "POST":
        try:
            chest_in = parse_decimal(request.form.get("chest_in", ""), "Chest (in)", 20, 75)
            waist_in = parse_decimal(request.form.get("waist_in", ""), "Waist (in)", 18, 70)
            hip_in = parse_decimal(request.form.get("hip_in", ""), "Hip (in)", 22, 80)
            shoulder_in = parse_decimal(
                request.form.get("shoulder_in", ""), "Shoulder (in)", 10, 30
            )
            sleeve_in = parse_decimal(
                request.form.get("sleeve_in", ""), "Sleeve Length (in)", 12, 42
            )
            inseam_in = parse_decimal(
                request.form.get("inseam_in", ""), "Inseam (in)", 15, 45
            )
            neck_in = parse_decimal(request.form.get("neck_in", ""), "Neck (in)", 10, 26)
            height_cm = parse_decimal(
                request.form.get("height_cm", ""), "Height (cm)", 90, 240
            )
        except ValueError as exc:
            flash(str(exc), "danger")
            return render_template(
                "measurements.html",
                measurement=request.form,
                fit_preferences=FIT_PREFERENCES,
            ), 400

        fit_preference = request.form.get("fit_preference", "Regular").strip()
        if fit_preference not in FIT_PREFERENCES:
            flash("Invalid fit preference selected.", "danger")
            return render_template(
                "measurements.html",
                measurement=request.form,
                fit_preferences=FIT_PREFERENCES,
            ), 400

        notes = request.form.get("notes", "").strip()[:500]

        item = {
            "customer_id": customer_id,
            "chest_in": chest_in,
            "waist_in": waist_in,
            "hip_in": hip_in,
            "shoulder_in": shoulder_in,
            "sleeve_in": sleeve_in,
            "inseam_in": inseam_in,
            "neck_in": neck_in,
            "height_cm": height_cm,
            "fit_preference": fit_preference,
            "notes": notes,
            "updated_at": utc_now_iso(),
        }

        try:
            measurements_table.put_item(Item=item)
            logger.info("Updated measurements for customer_id=%s", customer_id)
            flash("Body measurements saved successfully.", "success")
            return redirect(url_for("customer_measurements"))
        except (ClientError, BotoCoreError) as exc:
            logger.error("Error saving measurements: %s", str(exc))
            flash("Failed to save measurements to DynamoDB.", "danger")
            return render_template(
                "measurements.html",
                measurement=item,
                fit_preferences=FIT_PREFERENCES,
            ), 500

    try:
        measurement = measurements_table.get_item(
            Key={"customer_id": customer_id}
        ).get("Item")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error fetching measurements: %s", str(exc))
        flash("Could not retrieve saved measurements.", "danger")
        measurement = None

    return render_template(
        "measurements.html",
        measurement=measurement,
        fit_preferences=FIT_PREFERENCES,
    )


@app.route("/customer/book", methods=["GET", "POST"])
@login_required("customer")
def book_appointment():
    """Book a stitching or alteration appointment with pickup and delivery dates."""
    customer_id = session["user_id"]
    try:
        approved_tailors = get_approved_tailors()
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error loading approved tailors: %s", str(exc))
        approved_tailors = []

    if request.method == "POST":
        service_type = request.form.get("service_type", "").strip()
        garment_type = request.form.get("garment_type", "").strip()
        preferred_tailor_id = request.form.get("tailor_id", "").strip()
        pickup_address = request.form.get("pickup_address", "").strip()
        preferences = request.form.get("preferences", "").strip()

        if service_type not in SERVICE_TYPES:
            flash("Please choose a valid tailoring service type.", "danger")
            return render_template(
                "book_appointment.html",
                service_types=SERVICE_TYPES,
                tailors=approved_tailors,
                min_date=today_iso(),
            ), 400

        if len(garment_type) < 2 or len(garment_type) > 100:
            flash("Garment type must be between 2 and 100 characters.", "danger")
            return render_template(
                "book_appointment.html",
                service_types=SERVICE_TYPES,
                tailors=approved_tailors,
                min_date=today_iso(),
            ), 400

        if len(pickup_address) < 5 or len(pickup_address) > 250:
            flash("Pickup/delivery address must be between 5 and 250 characters.", "danger")
            return render_template(
                "book_appointment.html",
                service_types=SERVICE_TYPES,
                tailors=approved_tailors,
                min_date=today_iso(),
            ), 400

        try:
            appointment_date = validate_date_string(
                request.form.get("appointment_date", ""), "Appointment Date"
            )
            pickup_date = validate_date_string(
                request.form.get("pickup_date", ""), "Pickup Date"
            )
            delivery_date = validate_date_string(
                request.form.get("delivery_date", ""), "Delivery Date"
            )
        except ValueError as exc:
            flash(str(exc), "danger")
            return render_template(
                "book_appointment.html",
                service_types=SERVICE_TYPES,
                tailors=approved_tailors,
                min_date=today_iso(),
            ), 400

        today = today_iso()
        if appointment_date < today or pickup_date < today:
            flash("Appointment and pickup dates cannot be in the past.", "danger")
            return render_template(
                "book_appointment.html",
                service_types=SERVICE_TYPES,
                tailors=approved_tailors,
                min_date=today,
            ), 400

        if pickup_date < appointment_date:
            flash("Pickup date cannot be earlier than the appointment date.", "danger")
            return render_template(
                "book_appointment.html",
                service_types=SERVICE_TYPES,
                tailors=approved_tailors,
                min_date=today,
            ), 400

        if delivery_date <= pickup_date:
            flash("Delivery date must be at least one day after the pickup date.", "danger")
            return render_template(
                "book_appointment.html",
                service_types=SERVICE_TYPES,
                tailors=approved_tailors,
                min_date=today,
            ), 400

        assigned_tailor_id = "UNASSIGNED"
        assigned_tailor_name = ""
        initial_status = "Pending Assignment"

        if preferred_tailor_id:
            tailor_match = next(
                (t for t in approved_tailors if t["tailor_id"] == preferred_tailor_id),
                None,
            )
            if not tailor_match:
                flash("Selected tailor is not available or not approved.", "danger")
                return render_template(
                    "book_appointment.html",
                    service_types=SERVICE_TYPES,
                    tailors=approved_tailors,
                    min_date=today,
                ), 400
            assigned_tailor_id = tailor_match["tailor_id"]
            assigned_tailor_name = tailor_match["full_name"]
            initial_status = "Assigned"

        now = utc_now_iso()
        order_id = generate_order_id()
        order_item = {
            "order_id": order_id,
            "customer_id": customer_id,
            "customer_name": session["full_name"],
            "tailor_id": assigned_tailor_id,
            "tailor_name": assigned_tailor_name,
            "service_type": service_type,
            "garment_type": garment_type,
            "appointment_date": appointment_date,
            "pickup_date": pickup_date,
            "delivery_date": delivery_date,
            "pickup_address": pickup_address,
            "preferences": preferences[:600],
            "status": initial_status,
            "tailor_notes": "",
            "notification_status": "Pending",
            "notification_message_id": "",
            "created_at": now,
            "updated_at": now,
        }

        try:
            orders_table.put_item(
                Item=order_item,
                ConditionExpression="attribute_not_exists(order_id)",
            )
        except (ClientError, BotoCoreError) as exc:
            logger.error("Failed to create booking: %s", str(exc))
            flash("Failed to save your booking in DynamoDB.", "danger")
            return render_template(
                "book_appointment.html",
                service_types=SERVICE_TYPES,
                tailors=approved_tailors,
                min_date=today,
            ), 500

        # Publish non-PII booking confirmation via Amazon SNS and record result.
        notif_status, msg_id = publish_booking_notification(
            order_item, session["email"], "BookingConfirmation"
        )
        try:
            orders_table.update_item(
                Key={"order_id": order_id},
                UpdateExpression="SET notification_status = :ns, notification_message_id = :mid",
                ExpressionAttributeValues={":ns": notif_status, ":mid": msg_id},
            )
        except (ClientError, BotoCoreError) as exc:
            logger.warning("Could not update notification metadata for %s: %s", order_id, str(exc))

        if "Failed" in notif_status:
            flash(
                f"Booking {order_id} created, but SNS notification failed. Check server logs.",
                "warning",
            )
        elif "Skipped" in notif_status:
            flash(
                f"Booking {order_id} created! (SNS email skipped because SNS_TOPIC_ARN is not set.)",
                "info",
            )
        else:
            flash(
                f"Booking {order_id} created and published to Amazon SNS (MessageId: {msg_id}).",
                "success",
            )

        return redirect(url_for("order_detail", order_id=order_id))

    return render_template(
        "book_appointment.html",
        service_types=SERVICE_TYPES,
        tailors=approved_tailors,
        min_date=today_iso(),
    )


@app.route("/customer/orders/<order_id>/cancel", methods=["POST"])
@login_required("customer")
def cancel_order(order_id: str):
    """Allow customer to cancel their own order if not yet in stitching/delivered."""
    customer_id = session["user_id"]
    try:
        orders_table.update_item(
            Key={"order_id": order_id},
            UpdateExpression="SET #st = :cancelled, updated_at = :now",
            ConditionExpression=(
                "attribute_exists(order_id) AND customer_id = :cid "
                "AND (#st = :s1 OR #st = :s2)"
            ),
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":cancelled": "Cancelled",
                ":now": utc_now_iso(),
                ":cid": customer_id,
                ":s1": "Pending Assignment",
                ":s2": "Assigned",
            },
        )
        flash(f"Order {order_id} has been cancelled.", "info")
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code == "ConditionalCheckFailedException":
            flash(
                "Only your own orders in 'Pending Assignment' or 'Assigned' status can be cancelled.",
                "warning",
            )
        else:
            logger.error("Error cancelling order %s: %s", order_id, code)
            flash("Unable to cancel order right now.", "danger")
    return redirect(url_for("customer_dashboard"))


# ---------------------------------------------------------------------------
# Shared Order Detail, Feedback & Escalation Routes
# ---------------------------------------------------------------------------
@app.route("/orders/<order_id>")
@login_required()
def order_detail(order_id: str):
    """Show full order progress, pickup/delivery schedule, and authorized measurements."""
    user_id = session["user_id"]
    role = session["role"]

    try:
        order = orders_table.get_item(Key={"order_id": order_id}).get("Item")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error fetching order %s: %s", order_id, str(exc))
        abort(500, description="Database error loading order.")

    if not order:
        abort(404, description="Order not found.")

    # Strict ownership/assignment authorization check.
    if role == "customer" and order["customer_id"] != user_id:
        abort(403, description="You can only view your own orders.")
    if role == "tailor" and order.get("tailor_id") != user_id:
        abort(403, description="You can only view orders assigned to you.")

    measurement = None
    records: list[dict] = []
    try:
        measurement = measurements_table.get_item(
            Key={"customer_id": order["customer_id"]}
        ).get("Item")
        records = query_all(
            feedback_table,
            IndexName="OrderRecordsIndex",
            KeyConditionExpression="order_id = :oid",
            ExpressionAttributeValues={":oid": order_id},
            ScanIndexForward=False,
        )
    except (ClientError, BotoCoreError) as exc:
        logger.warning("Partial read error on order %s: %s", order_id, str(exc))

    return render_template(
        "order_detail.html",
        order=order,
        measurement=measurement,
        records=records,
        statuses=ORDER_STATUSES,
    )


@app.route("/orders/<order_id>/feedback", methods=["POST"])
@login_required("customer")
def submit_feedback_or_escalation(order_id: str):
    """Allow the owning customer to submit order feedback or raise an escalation."""
    customer_id = session["user_id"]
    try:
        order = orders_table.get_item(Key={"order_id": order_id}).get("Item")
    except (ClientError, BotoCoreError):
        flash("Could not verify order ownership.", "danger")
        return redirect(url_for("customer_dashboard"))

    if not order or order["customer_id"] != customer_id:
        abort(403, description="You can only submit feedback on your own orders.")

    record_type = request.form.get("record_type", "").strip()
    subject = request.form.get("subject", "").strip()
    message = request.form.get("message", "").strip()

    if record_type not in ("feedback", "escalation"):
        flash("Invalid submission type.", "danger")
        return redirect(url_for("order_detail", order_id=order_id))

    if len(subject) < 3 or len(subject) > 120:
        flash("Subject must be between 3 and 120 characters.", "danger")
        return redirect(url_for("order_detail", order_id=order_id))

    if len(message) < 5 or len(message) > 800:
        flash("Message must be between 5 and 800 characters.", "danger")
        return redirect(url_for("order_detail", order_id=order_id))

    rating = 0
    initial_status = "Open"
    if record_type == "feedback":
        try:
            rating = int(request.form.get("rating", "5"))
            if rating < 1 or rating > 5:
                raise ValueError
        except ValueError:
            flash("Rating must be between 1 and 5.", "danger")
            return redirect(url_for("order_detail", order_id=order_id))
        initial_status = "Submitted"

    now = utc_now_iso()
    record = {
        "record_id": str(uuid.uuid4()),
        "record_type": record_type,
        "order_id": order_id,
        "customer_id": customer_id,
        "customer_name": session["full_name"],
        "rating": rating,
        "subject": subject,
        "message": message,
        "status": initial_status,
        "admin_response": "",
        "resolved_by": "",
        "created_at": now,
        "updated_at": now,
    }

    try:
        feedback_table.put_item(
            Item=record,
            ConditionExpression="attribute_not_exists(record_id)",
        )
        flash(
            "Escalation ticket raised. An administrator will review it shortly."
            if record_type == "escalation"
            else "Thank you! Your feedback has been recorded.",
            "success",
        )
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error saving %s for order %s: %s", record_type, order_id, str(exc))
        flash("Could not save your submission in DynamoDB.", "danger")

    return redirect(url_for("order_detail", order_id=order_id))


# ---------------------------------------------------------------------------
# Tailor Routes
# ---------------------------------------------------------------------------
@app.route("/tailor/dashboard")
@login_required("tailor")
def tailor_dashboard():
    """Render the tailor dashboard with approval status and assigned orders."""
    tailor_id = session["user_id"]
    try:
        profile = get_tailor_profile(tailor_id)
        if profile and profile.get("approval_status") == "Approved":
            orders = query_all(
                orders_table,
                IndexName="TailorOrdersIndex",
                KeyConditionExpression="tailor_id = :tid",
                ExpressionAttributeValues={":tid": tailor_id},
                ScanIndexForward=False,
            )
        else:
            orders = []
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error loading tailor dashboard: %s", str(exc))
        flash("Failed to load tailor dashboard from DynamoDB.", "danger")
        profile = None
        orders = []

    return render_template(
        "tailor_dashboard.html",
        profile=profile,
        orders=orders,
        tailor_statuses=TAILOR_PROGRESS_STATUSES,
    )


@app.route("/tailor/orders/<order_id>/update", methods=["POST"])
@login_required("tailor")
def tailor_update_order(order_id: str):
    """Allow an approved tailor to update progress and notes on an assigned order."""
    tailor_id = session["user_id"]
    try:
        profile = get_tailor_profile(tailor_id)
    except (ClientError, BotoCoreError):
        flash("Unable to verify tailor approval status.", "danger")
        return redirect(url_for("tailor_dashboard"))

    if not profile or profile.get("approval_status") != "Approved":
        abort(403, description="Only approved tailors can update orders.")

    new_status = request.form.get("status", "").strip()
    tailor_notes = request.form.get("tailor_notes", "").strip()[:500]
    delivery_date_raw = request.form.get("delivery_date", "").strip()

    if new_status not in TAILOR_PROGRESS_STATUSES:
        flash("Invalid order status selected.", "danger")
        return redirect(url_for("tailor_dashboard"))

    try:
        delivery_date = validate_date_string(delivery_date_raw, "Delivery Date")
    except ValueError as exc:
        flash(str(exc), "danger")
        return redirect(url_for("tailor_dashboard"))

    try:
        updated = orders_table.update_item(
            Key={"order_id": order_id},
            UpdateExpression=(
                "SET #st = :st, tailor_notes = :notes, "
                "delivery_date = :dd, updated_at = :now"
            ),
            ConditionExpression=(
                "attribute_exists(order_id) AND tailor_id = :tid AND #st <> :cancelled"
            ),
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":st": new_status,
                ":notes": tailor_notes,
                ":dd": delivery_date,
                ":now": utc_now_iso(),
                ":tid": tailor_id,
                ":cancelled": "Cancelled",
            },
            ReturnValues="ALL_NEW",
        )
        updated_order = updated.get("Attributes")
        if updated_order and new_status in ("Ready for Delivery", "Delivered"):
            customer = get_user_by_id(updated_order["customer_id"])
            if customer and customer.get("email"):
                publish_booking_notification(
                    updated_order, customer["email"], f"Order{new_status.replace(' ', '')}"
                )

        flash(f"Order {order_id} updated to '{new_status}'.", "success")
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code == "ConditionalCheckFailedException":
            flash("Order not found, cancelled, or not assigned to you.", "warning")
        else:
            logger.error("Tailor update failed for %s: %s", order_id, code)
            flash("Database error while updating order.", "danger")

    return redirect(url_for("tailor_dashboard"))


# ---------------------------------------------------------------------------
# Administrator Routes
# ---------------------------------------------------------------------------
@app.route("/admin/dashboard")
@login_required("admin")
def admin_dashboard():
    """Render admin console for tailor approvals, order assignment, feedback & escalations."""
    try:
        all_tailors = scan_all(tailors_table)
        all_orders = scan_all(orders_table)
        all_records = scan_all(feedback_table)
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error loading admin dashboard: %s", str(exc))
        flash("Failed to load administrative records from DynamoDB.", "danger")
        all_tailors, all_orders, all_records = [], [], []

    all_tailors.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    all_orders.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    all_records.sort(key=lambda x: x.get("created_at", ""), reverse=True)

    approved_tailors = [t for t in all_tailors if t.get("approval_status") == "Approved"]
    pending_tailors = [t for t in all_tailors if t.get("approval_status") == "Pending"]
    escalations = [r for r in all_records if r.get("record_type") == "escalation"]
    feedbacks = [r for r in all_records if r.get("record_type") == "feedback"]

    return render_template(
        "admin_dashboard.html",
        all_tailors=all_tailors,
        approved_tailors=approved_tailors,
        pending_tailors=pending_tailors,
        orders=all_orders,
        escalations=escalations,
        feedbacks=feedbacks,
        escalation_statuses=ESCALATION_STATUSES,
    )


@app.route("/admin/tailors/<tailor_id>/decision", methods=["POST"])
@login_required("admin")
def admin_tailor_decision(tailor_id: str):
    """Approve or reject a tailor registration."""
    decision = request.form.get("decision", "").strip()
    if decision not in ("Approved", "Rejected"):
        flash("Invalid decision value.", "danger")
        return redirect(url_for("admin_dashboard"))

    try:
        tailors_table.update_item(
            Key={"tailor_id": tailor_id},
            UpdateExpression=(
                "SET approval_status = :st, approved_by = :adm, updated_at = :now"
            ),
            ConditionExpression="attribute_exists(tailor_id)",
            ExpressionAttributeValues={
                ":st": decision,
                ":adm": session["email"],
                ":now": utc_now_iso(),
            },
        )
        flash(f"Tailor profile updated to '{decision}'.", "success")
    except ClientError as exc:
        logger.error("Error updating tailor %s: %s", tailor_id, str(exc))
        flash("Could not update tailor approval status.", "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/orders/<order_id>/assign", methods=["POST"])
@login_required("admin")
def admin_assign_tailor(order_id: str):
    """Assign an approved tailor to a booking."""
    tailor_id = request.form.get("tailor_id", "").strip()
    if not tailor_id:
        flash("Please select an approved tailor.", "danger")
        return redirect(url_for("admin_dashboard"))

    try:
        tailor = get_tailor_profile(tailor_id)
        if not tailor or tailor.get("approval_status") != "Approved":
            flash("Selected tailor does not exist or is not approved.", "danger")
            return redirect(url_for("admin_dashboard"))

        updated = orders_table.update_item(
            Key={"order_id": order_id},
            UpdateExpression=(
                "SET tailor_id = :tid, tailor_name = :tname, "
                "#st = :assigned, updated_at = :now"
            ),
            ConditionExpression="attribute_exists(order_id) AND #st <> :cancelled",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":tid": tailor_id,
                ":tname": tailor["full_name"],
                ":assigned": "Assigned",
                ":now": utc_now_iso(),
                ":cancelled": "Cancelled",
            },
            ReturnValues="ALL_NEW",
        )
        order = updated.get("Attributes")
        if order:
            customer = get_user_by_id(order["customer_id"])
            if customer and customer.get("email"):
                publish_booking_notification(
                    order, customer["email"], "TailorAssigned"
                )
        flash(f"Order {order_id} assigned to {tailor['full_name']}.", "success")
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code == "ConditionalCheckFailedException":
            flash("Order not found or already cancelled.", "warning")
        else:
            logger.error("Error assigning tailor to %s: %s", order_id, code)
            flash("Failed to assign tailor.", "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/records/<record_id>/resolve", methods=["POST"])
@login_required("admin")
def admin_resolve_record(record_id: str):
    """Respond to customer feedback or update escalation resolution status."""
    new_status = request.form.get("status", "").strip()
    admin_response = request.form.get("admin_response", "").strip()[:600]

    if new_status not in ("Submitted", "Open", "In Review", "Resolved"):
        flash("Invalid ticket status.", "danger")
        return redirect(url_for("admin_dashboard"))

    try:
        feedback_table.update_item(
            Key={"record_id": record_id},
            UpdateExpression=(
                "SET #st = :st, admin_response = :resp, "
                "resolved_by = :adm, updated_at = :now"
            ),
            ConditionExpression="attribute_exists(record_id)",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":st": new_status,
                ":resp": admin_response,
                ":adm": session["email"],
                ":now": utc_now_iso(),
            },
        )
        flash("Feedback/escalation record updated.", "success")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error updating record %s: %s", record_id, str(exc))
        flash("Could not update record in DynamoDB.", "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/sns-subscribe", methods=["POST"])
@login_required("admin")
def admin_sns_subscribe():
    """Subscribe a test email address to the SNS topic with optional recipient filter."""
    if not SNS_TOPIC_ARN:
        flash("SNS_TOPIC_ARN is not configured in the environment.", "warning")
        return redirect(url_for("admin_dashboard"))

    email = request.form.get("email", "").lower().strip()
    use_filter = request.form.get("use_filter") == "on"
    if not EMAIL_REGEX.match(email):
        flash("Please enter a valid email address for SNS subscription.", "danger")
        return redirect(url_for("admin_dashboard"))

    attributes = {}
    if use_filter:
        attributes["FilterPolicy"] = json.dumps({"recipient_email": [email]})

    try:
        resp = sns_client.subscribe(
            TopicArn=SNS_TOPIC_ARN,
            Protocol="email",
            Endpoint=email,
            Attributes=attributes,
        )
        sub_arn = resp.get("SubscriptionArn", "pending confirmation")
        flash(
            f"Subscription request submitted for {email} (Status: {sub_arn}). "
            "The recipient must click the AWS confirmation email before notifications arrive.",
            "info",
        )
    except (ClientError, BotoCoreError) as exc:
        logger.error("SNS subscribe failed: %s", str(exc))
        flash("Failed to subscribe email to SNS topic. Check IAM sns:Subscribe permission.", "danger")

    return redirect(url_for("admin_dashboard"))


# ---------------------------------------------------------------------------
# Error Handlers (Safe messages without exposing secrets or stack traces)
# ---------------------------------------------------------------------------
@app.errorhandler(400)
@app.errorhandler(403)
@app.errorhandler(404)
@app.errorhandler(500)
def handle_http_error(error):
    """Render a clean error page for HTTP errors."""
    code = getattr(error, "code", 500)
    description = getattr(error, "description", "An unexpected error occurred.")
    return (
        render_template("error.html", code=code, message=description),
        code,
    )


# ---------------------------------------------------------------------------
# Flask CLI Command for Secure Admin Initialization
# ---------------------------------------------------------------------------
@app.cli.command("init-admin")
@click.option("--email", prompt=True, help="Administrator email address.")
@click.option("--name", prompt="Full name", default="System Administrator")
@click.option("--phone", prompt="Phone number", default="555-0100")
@click.option(
    "--password",
    prompt=True,
    hide_input=True,
    confirmation_prompt=True,
    help="Administrator password (minimum 8 characters).",
)
def init_admin_command(email: str, name: str, phone: str, password: str):
    """Securely initialize an Administrator account in DynamoDB."""
    normalized_email = email.lower().strip()
    if not EMAIL_REGEX.match(normalized_email):
        raise click.ClickException("Invalid email address format.")
    if len(password) < 8:
        raise click.ClickException("Password must be at least 8 characters long.")

    try:
        user_id = create_user_record(
            email=normalized_email,
            full_name=name,
            phone=phone,
            password=password,
            role="admin",
        )
        click.echo(f"Administrator created successfully (user_id={user_id}).")
    except ClientError as exc:
        err_code = exc.response.get("Error", {}).get("Code", "")
        if err_code == "TransactionCanceledException":
            raise click.ClickException("An account with that email already exists.")
        raise click.ClickException(f"AWS DynamoDB error: {err_code}")
    except BotoCoreError as exc:
        raise click.ClickException(f"AWS connection error: {str(exc)}")


if __name__ == "__main__":
    # Local development server only. Use Gunicorn on EC2.
    debug_mode = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    port = int(os.getenv("PORT", "5000"))
    app.run(host="127.0.0.1", port=port, debug=debug_mode)
