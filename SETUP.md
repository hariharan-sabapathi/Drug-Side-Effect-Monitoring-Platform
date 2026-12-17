# Setup Guide: AWS S3, tools, and running everything locally in VS Code

This guide takes you from a fresh laptop to a running pipeline. Do the steps in order.
Commands are for **macOS / Linux** (bash or zsh). On Windows, use **WSL2 (Ubuntu)** and run
everything inside it; the commands are the same.

| Part | What you do | Time |
|---|---|---|
| 1 | Install the tools (Python 3.11, Java 17, Docker, VS Code, AWS CLI) | 20 min |
| 2 | Open the project in VS Code, create the venv, run the tests | 10 min |
| 3 | Create the S3 bucket + IAM user + access key in AWS | 15 min |
| 4 | Fill in `.env` and check the AWS connection | 5 min |
| 5 | Run one quarter on the laptop, without Airflow (optional) | ~10 min |
| 6 | Start Airflow in Docker and run the pipeline | 10 min + ~10 min per quarter |
| 7 | Backfill 4 quarters, findings, validation, benchmark | ~1 h |

You can run everything **without AWS** first (a local folder as the "lake", see 5a). It's the fastest
way to see the whole pipeline work before you create anything in AWS.

---

## Part 1: Install the tools

### 1.1 Python 3.11
PySpark 3.5 supports Python 3.8 to 3.12. The project pins **3.11** (the same as the Docker image).

```bash
# macOS (Homebrew)
brew install python@3.11
```
```bash
# Ubuntu / WSL2
sudo apt-get update && sudo apt-get install -y python3.11 python3.11-venv
```
```bash
python3.11 --version
```

### 1.2 Java 17 (PySpark needs a JVM)
```bash
# macOS
brew install openjdk@17
```
```bash
# macOS: make it the default Java (add this line to ~/.zshrc too)
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
```
```bash
# Ubuntu / WSL2
sudo apt-get install -y openjdk-17-jdk-headless
```
```bash
# Ubuntu / WSL2: add this line to ~/.bashrc too
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
```
```bash
java -version      # must say 17
```
Java 21 or newer does **not** work with Spark 3.5. If `java -version` shows another version,
set `JAVA_HOME` as above.

### 1.3 Docker Desktop
Install Docker Desktop (https://www.docker.com/products/docker-desktop/). Then open
**Settings → Resources** and give Docker **at least 8 GB of memory** and 4 CPUs (Spark runs inside
the Airflow container with a 6 GB driver). Check that it works:
```bash
docker --version
```
```bash
docker compose version
```

### 1.4 VS Code + extensions
Install VS Code. When you open the project, it suggests the recommended extensions from
`.vscode/extensions.json`. Accept them: **Python**, **Ruff**, **Docker**.

### 1.5 AWS CLI v2 (optional, but handy for checking the bucket)
macOS: `brew install awscli`. Linux: https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html
```bash
aws --version
```

---

## Part 2: Open the project and run the tests

1. Unzip the project and open the folder in VS Code (**File → Open Folder…** →
   `Drug-Side-Effects-Platform`).
2. Open a terminal in VS Code (**Terminal → New Terminal**). All commands below run in the
   project folder.

```bash
python3.11 -m venv .venv
```
```bash
source .venv/bin/activate
```
```bash
pip install --upgrade pip && pip install -e ".[dev]"
```

3. Pick the interpreter: **Ctrl/Cmd+Shift+P → Python: Select Interpreter → `.venv`**.
   (`.vscode/settings.json` already points to `.venv/bin/python`.)
4. Run the lint and the tests (Java 17 must be active):

```bash
ruff check .
```
```bash
pytest -q
```

You should see all tests pass. `tests/test_dag.py` is **skipped** on the laptop because Airflow
isn't installed there. It runs in CI and in the Docker image (Part 6.5). The first run takes
~1–2 minutes because Spark starts.

VS Code shortcuts: the **Testing** panel (flask icon) runs the tests, and
**Terminal → Run Task…** lists every command of this guide (`.vscode/tasks.json`).

---

## Part 3: AWS: bucket, IAM user, access key

You need an AWS account. All steps are in the AWS Console. Pick one region (e.g. `us-east-1`) and
use it everywhere.

### 3.1 Create the bucket
1. **S3 → Create bucket**.
2. **Bucket name**: something globally unique, e.g. `drug-safety-lake-<your-initials>-2026`.
   This is your `<BUCKET_NAME>`.
3. **Region**: your region (e.g. `us-east-1`).
4. **Object Ownership**: ACLs disabled (default).
5. **Block all public access**: **ON** (default; leave all 4 boxes ticked).
6. **Bucket Versioning**: Disable (the pipeline handles versions with run folders).
7. **Default encryption**: **SSE-S3** (Amazon S3 managed keys), Bucket Key enabled.
8. **Create bucket**.

Or with the CLI (as an admin user):
```bash
aws s3api create-bucket --bucket <BUCKET_NAME> --region us-east-1
```
```bash
aws s3api put-public-access-block --bucket <BUCKET_NAME> --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
```
(For regions other than `us-east-1`, add `--create-bucket-configuration LocationConstraint=<region>`
to the first command.) New buckets are encrypted with SSE-S3 by default.

### 3.2 Create the IAM policy (least privilege)
1. Open `aws/iam_policy.json` in VS Code and **copy it to a scratch file** (don't edit the committed
   file: it must keep the `<BUCKET_NAME>` placeholder).
2. In the copy, replace every `<BUCKET_NAME>` with your bucket name.
3. **IAM → Policies → Create policy → JSON**. Paste the edited policy.
4. **Name**: `drug-safety-pipeline-s3`. **Create policy**.

What the policy allows:
- `s3:ListBucket` on the bucket.
- `s3:GetObject` and `s3:PutObject` on `landing/*`, `bronze/*`, `silver/*`, `gold/*` and `_manifests/*`.
- `s3:DeleteObject` **only** on `bronze/*`, `silver/*` and `gold/*`, to clean up old run folders and
  Spark's temporary files. **Never** on `landing/*` or the whole bucket.
- Multipart-upload housekeeping (large uploads are sent in parts).

### 3.3 Create the IAM user and its access key
1. **IAM → Users → Create user**. Name: `drug-safety-pipeline`. **No** console access.
2. **Permissions → Attach policies directly** → tick `drug-safety-pipeline-s3` → **Create user**.
3. Open the user → **Security credentials → Create access key** → use case
   **"Application running outside AWS"** → **Create**.
4. Copy the **Access key ID** and **Secret access key** now: the secret is shown only once.
   **Never** paste these into a committed file, a chat, or a screenshot.

### 3.4 Cost
One quarter in S3 is about 2.9 GB of ZIPs plus about 2.7 GB of JSONL.gz, plus ~100 MB of Parquet.
That's ~22 GB for 4 quarters, about **$0.50 a month** in S3 Standard. Downloads from openFDA are free.
Spark runs on your laptop, so there's no compute cost. Requests (PUT/GET) cost cents.
To stop all costs, empty and delete the bucket.

---

## Part 4: Fill in `.env` and check the connection

```bash
cp .env.example .env
```
Open `.env` in VS Code and set:

```ini
AWS_ACCESS_KEY_ID=AKIA...            # from 3.3
AWS_SECRET_ACCESS_KEY=...            # from 3.3
AWS_REGION=us-east-1                 # your bucket's region
AWS_DEFAULT_REGION=us-east-1
BUCKET_NAME=drug-safety-lake-xx-2026 # from 3.1
LAKE_URI=                            # leave empty -> s3://$BUCKET_NAME
START_QUARTER=2025q4
```
`.env` is in `.gitignore`. Never commit it.

### 4.1 S3 jars for laptop Spark (once)
Spark needs two extra jars to talk to S3 (`s3a://`). Their version must match the Hadoop version
inside PySpark (3.3.4 for PySpark 3.5.5). This script finds the right versions and downloads them
to `./jars` (git-ignored):
```bash
scripts/get_s3_jars.sh
```
(The Docker image does the same thing at build time, so this is only for laptop runs.)

### 4.2 Check AWS end to end
```bash
set -a && source .env && set +a
```
```bash
python scripts/check_s3.py
```
Expected output ends with `All good: AWS credentials, bucket policy and s3a jars work.`
It writes and reads a small file with boto3, then writes and reads a small Parquet table with
Spark through `s3a://`.

| Error | Fix |
|---|---|
| `AccessDenied` | The policy's bucket name is wrong, or the policy isn't attached to the user. |
| `NoSuchBucket` / `301 Moved Permanently` | `AWS_REGION` doesn't match the bucket's region. |
| `ClassNotFoundException: S3AFileSystem` | Run `scripts/get_s3_jars.sh`, and run from the project folder. |
| `NoSuchMethodError` in AWS classes | Jar versions don't match PySpark's Hadoop. Delete `jars/` and rerun the script. |
| `InvalidAccessKeyId` / `SignatureDoesNotMatch` | Re-copy the keys into `.env` (no quotes or spaces). |

Optional check with the AWS CLI:
```bash
aws s3 ls s3://$BUCKET_NAME/_manifests/
```

---

## Part 5: Run on the laptop, without Airflow (optional but recommended)

`python -m drug_safety.pipeline` runs the same 7 steps as the DAG in one process
(resolve → check → ingest → bronze → silver → gold → publish).

### 5a. Quick try with a local folder as the lake (no AWS needed)
2 files of one quarter (~24,000 reports), written to `./lake-dev`:
```bash
LAKE_URI=./lake-dev python -m drug_safety.pipeline --quarter 2025q4 --max-files 2 --min-reports 1000
```
`--max-files` is for development only: the manifest is marked `"sample": true`. Always use a
separate `LAKE_URI` for it, never your real bucket.

### 5b. One full quarter into S3
```bash
set -a && source .env && set +a
```
```bash
SPARK_DRIVER_MEMORY=6g python -m drug_safety.pipeline --quarter 2025q4
```
This downloads ~2.9 GB from openFDA and uploads ~5.6 GB to S3, so your upload speed matters.
Uploads happen while files are converted, and 3 files are processed at a time
(`INGEST_WORKERS`). Then the Spark jobs take a few minutes.

In VS Code: **Run and Debug** (Ctrl/Cmd+Shift+D) → *Pipeline: one quarter (local, no Airflow)* lets
you set breakpoints in any step.

---

## Part 6: Airflow in Docker

### 6.1 Build and start
```bash
docker compose up -d --build
```
The first build takes 5–10 minutes. It installs Airflow 2.11, Java 17, PySpark 3.5.5 and the
matching S3 jars. Check that the containers are up:
```bash
docker compose ps
```
`postgres`, `airflow-webserver` and `airflow-scheduler` should be `running (healthy)`.
`airflow-init` should be `exited (0)`.

### 6.2 Open the UI
http://localhost:8080 (user `airflow`, password `airflow`; change both in `.env`).
The DAG `drug_events_quarterly_pipeline` starts **paused**.

### 6.3 Run one quarter end to end first
In the UI: **DAG → ▶ Trigger DAG w/ config** → `{"quarter": "2025q4", "force_reload": false}`.
Or from the terminal:
```bash
scripts/backfill.sh 2025q4 2025q4
```
Note: **unpausing the DAG immediately starts one scheduled run** for the latest Monday. With no
`quarter` param, it processes the newest unpublished quarter. That's expected.

### 6.4 Watch it
- **Grid view**: the 7 tasks turn green one by one.
- **Logs**: click a task → *Logs* (Spark job logs are in `bronze_job`, `silver_job`, `gold_job`).
- On disk: `./logs/`.
- Result: `aws s3 cp s3://$BUCKET_NAME/_manifests/drug_events/2025q4.json -`

### 6.5 Run all tests inside the image (includes the DAG test)
```bash
docker run --rm -v "$PWD":/project:ro --entrypoint bash drug-safety-airflow:latest -c "pip install -q pytest && cp -r /project /tmp/p && cd /tmp/p && export AIRFLOW_HOME=/tmp/af PYTHONPATH=/tmp/p/src && airflow db migrate >/dev/null 2>&1; python -m pytest -q -p no:cacheprovider"
```
All tests pass here, including `tests/test_dag.py`: the DAG loads with 7 tasks in the right order.

### 6.6 Stop
```bash
docker compose down        # stop (keeps the Airflow database)
```
```bash
docker compose down -v     # stop and delete the Airflow database volume
```

### Running Airflow against a local folder instead of S3
Set `LAKE_URI=/opt/airflow/lake` in `.env`. That folder is `./lake` in the project. Then run
`docker compose up -d`.

---

## Part 7: Backfill, findings, validation, benchmark

```bash
scripts/backfill.sh 2025q4 2026q3        # 4 quarters, one run after another
```
```bash
set -a && source .env && set +a
```
```bash
python -m drug_safety.analysis           # Spark SQL findings -> docs/findings.md + docs/charts/*.png
```
```bash
python -m drug_safety.validate           # compare with the openFDA API -> docs/validation.md
```
For the benchmark, copy a quarter's landing files to the laptop first (they're read many times):
```bash
mkdir -p benchmarks/data && aws s3 sync s3://$BUCKET_NAME/landing/drug_events benchmarks/data --exclude "*" --include "*.jsonl.gz"
```
```bash
python benchmarks/run_benchmark.py --landing benchmarks/data --sizes 1f 5f 1q 4q --runs 3 --pandas-mem-gb 12
```

Then put the real numbers in `README.md` (see the README sections *Key Findings*,
*pandas vs PySpark* and *Validation Results*).

---

## Part 8: GitHub (when you're ready to publish)

1. Check that nothing secret or large will be committed:
```bash
git status --ignored
```
   `.env`, `lake*/`, `logs/`, `jars/` and `benchmarks/data/` must be listed as **ignored**.
2. Search for leftovers:
```bash
grep -rn "AKIA\|aws_secret\|BUCKET_NAME=[a-z]" --exclude-dir=.venv --exclude=.env . || echo clean
```
3. CI (`.github/workflows/ci.yml`) runs `ruff check` and `pytest` (with Java 17 and Airflow) on
   every push.

---

## Command cheat sheet

| What | Command |
|---|---|
| Activate venv | `source .venv/bin/activate` |
| Load `.env` into the shell | `set -a && source .env && set +a` |
| Tests / lint | `pytest -q` / `ruff check .` |
| Check AWS | `python scripts/check_s3.py` |
| One quarter, no Airflow | `python -m drug_safety.pipeline --quarter 2025q4` |
| Reprocess a quarter, no Airflow | `python -m drug_safety.pipeline --quarter 2025q4 --force-reload` |
| What would a weekly run do? | `python -m drug_safety.pipeline` |
| Start / stop Airflow | `docker compose up -d --build` / `docker compose down` |
| Trigger quarters | `scripts/backfill.sh 2025q4 2026q3` |
| Reprocess a quarter in Airflow | `FORCE=true scripts/backfill.sh 2025q4 2025q4` |
| Findings + charts | `python -m drug_safety.analysis` |
| API validation | `python -m drug_safety.validate` |
| Benchmark | `python benchmarks/run_benchmark.py --landing <folder>` |
