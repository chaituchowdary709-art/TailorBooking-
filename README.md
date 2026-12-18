# TailorBooking

TailorBooking is a cloud-based web application built with **Python**, **Flask**, **Werkzeug**, **Boto3**, and **Gunicorn**, deployed on **Amazon EC2** with **Amazon DynamoDB**, **AWS IAM** (EC2 Instance Profile), and **Amazon SNS**. It streamlines tailoring appointments, customer body measurements, order progress tracking, garment pickup/delivery scheduling, feedback, and customer escalations.

---

## Repository Structure

```text
TailorBooking/
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── login.html
│   ├── register.html
│   ├── customer_dashboard.html
│   ├── measurements.html
│   ├── book_appointment.html
│   ├── order_detail.html
│   ├── tailor_dashboard.html
│   ├── admin_dashboard.html
│   └── error.html
├── app.py
├── requirements.txt
├── .env.example
├── .gitignore
├── tailorbooking-iam-policy.json
├── tailorbooking.service
└── README.md
```

---

## AWS Services Used

| Service | Purpose |
|---|---|
| **Amazon EC2** | Hosts the Python/Flask application served via Gunicorn and managed by `systemd`. |
| **Amazon DynamoDB** | NoSQL database storing users, tailor profiles, customer measurements, orders, and feedback/escalations. |
| **AWS IAM** | Provides least-privilege permissions to the EC2 instance via an IAM Role / Instance Profile (no hardcoded AWS keys). |
| **Amazon SNS** | Publishes automated non-PII booking confirmation and status-ready notifications to confirmed email subscribers. |

---

## Prerequisites

- An AWS account with permissions to create IAM roles/policies, DynamoDB tables, SNS topics, and an EC2 instance (default Region: `us-east-1`).
- A GitHub account to store and deploy the source code.
- Local SSH client (OpenSSH / Windows Terminal / PuTTY) to connect to your EC2 instance.

---

## Required Amazon DynamoDB Tables (`us-east-1`)

1. **`TailorBooking_Users`**
   - Partition Key: `user_id` (`String`)
   - GSI: `EmailIndex` — Partition Key: `email` (`String`)
2. **`TailorBooking_TailorProfiles`**
   - Partition Key: `tailor_id` (`String`)
   - GSI: `ApprovalStatusIndex` — Partition Key: `approval_status` (`String`), Sort Key: `created_at` (`String`)
3. **`TailorBooking_Measurements`**
   - Partition Key: `customer_id` (`String`)
4. **`TailorBooking_Orders`**
   - Partition Key: `order_id` (`String`)
   - GSI 1: `CustomerOrdersIndex` — Partition Key: `customer_id` (`String`), Sort Key: `created_at` (`String`)
   - GSI 2: `TailorOrdersIndex` — Partition Key: `tailor_id` (`String`), Sort Key: `created_at` (`String`)
5. **`TailorBooking_FeedbackEscalations`**
   - Partition Key: `record_id` (`String`)
   - GSI: `OrderRecordsIndex` — Partition Key: `order_id` (`String`), Sort Key: `created_at` (`String`)

---

## Environment Configuration

Flask and Gunicorn do **not** read `.env.example` automatically. On your EC2 instance (or local machine), copy `.env.example` to `.env` and replace all placeholders:

```bash
cp .env.example .env
chmod 600 .env
```

Generate a strong Flask session secret key:

```bash
python3 -c "import secrets; print(secrets.token_hex(32))"
```

How variables are loaded:
- `app.py` calls `load_dotenv()` from `python-dotenv` at startup.
- In production/EC2 deployment, `tailorbooking.service` also specifies `EnvironmentFile=/home/ubuntu/TailorBooking/.env` so `systemd` injects all variables directly into the Gunicorn process.

---

## EC2 Deployment Summary (Ubuntu 24.04 LTS)

1. Attach an IAM Instance Profile containing `tailorbooking-iam-policy.json` (with `<AWS_REGION>` and `<AWS_ACCOUNT_ID>` replaced) to your EC2 instance.
2. Open TCP port `22` (your IP only) and TCP port `5000` (your IP only for lab testing) in the EC2 Security Group.
3. SSH into the instance, install packages, clone the repository, and create `.venv`:

```bash
sudo apt update && sudo apt install -y git python3-venv python3-pip
git clone https://github.com/<YOUR_USERNAME>/TailorBooking.git
cd TailorBooking
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

4. Create and configure `.env`, then initialize the Administrator account securely:

```bash
cp .env.example .env
nano .env
chmod 600 .env
flask --app app init-admin
```

5. Install and start the `systemd` Gunicorn service:

```bash
sudo cp tailorbooking.service /etc/systemd/system/tailorbooking.service
sudo systemctl daemon-reload
sudo systemctl enable tailorbooking
sudo systemctl start tailorbooking
sudo systemctl status tailorbooking
```

6. Verify health and access the app:

```bash
curl http://127.0.0.1:5000/health
```

Open `http://<EC2_PUBLIC_IP>:5000` in your browser.

7. Updating the application after pushing changes to GitHub:

```bash
cd /home/ubuntu/TailorBooking
git pull origin main
source .venv/bin/activate
pip install -r requirements.txt
sudo systemctl restart tailorbooking
```

---

## Testing & Verification

- **Health Check:** `GET /health` returns HTTP `200` with JSON `{"status": "ok", ...}`.
- **Customer Workflow:** Register (`customer`), sign in, save body measurements, book an appointment, cancel a pending order, and submit feedback/escalation on an order.
- **Tailor Workflow:** Register (`tailor`) -> verify `Pending` block until admin approves -> sign in after approval -> view assigned order & customer measurements -> update stitching status and notes.
- **Admin Workflow:** Sign in with `init-admin` credentials -> approve tailor -> assign tailor to booking -> subscribe test email to SNS -> resolve customer escalation.
- **SNS Confirmation Note:** When an email is subscribed to SNS, its status starts as `PendingConfirmation`. The recipient must click the confirmation link in the email sent by AWS before notifications will be delivered to their inbox.

---

## Troubleshooting

- **`AccessDeniedException` in DynamoDB or SNS:** Verify the EC2 instance has the IAM Instance Profile attached and that `<AWS_REGION>` and `<AWS_ACCOUNT_ID>` were replaced in the IAM policy JSON.
- **`ResourceNotFoundException`:** Confirm all five DynamoDB table names and GSI names match `.env` and are created in the same Region as `AWS_REGION`.
- **Gunicorn fails to start:** Check logs with `sudo journalctl -u tailorbooking -n 50 --no-pager`. Verify `.venv` path, `.env` permissions, and `WorkingDirectory` in `tailorbooking.service`.
- **Session logged out on refresh:** Ensure `FLASK_SECRET_KEY` is set to a fixed 64-character hex string in `.env` and `SESSION_COOKIE_SECURE=false` when testing over HTTP.
