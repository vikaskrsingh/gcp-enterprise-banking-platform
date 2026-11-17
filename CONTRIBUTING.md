# Contributing to the Enterprise Banking Data Platform

Thank you for your interest in contributing to the **GCP Banking Lambda Architecture Data Platform**.

---

## 1. Development Workflow

1. **Fork and Clone**
   ```bash
   git clone https://github.com/<your-org>/gcp-project.git
   cd gcp-project
   ```

2. **Setup Virtual Environment**
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Or .venv\Scripts\activate on Windows
   make install
   ```

3. **Run Local Sandbox (Docker)**
   ```bash
   docker-compose up -d postgres-oltp pubsub-emulator
   ```

---

## 2. Quality & Verification Gates

Before submitting a Pull Request, all automated verification gates must pass:

```bash
# 1. Code Style and Static Security Analysis
make lint

# 2. Run Complete Test Suite
make test

# 3. Execute End-to-End Simulation
make simulate

# 4. Run CI Smoke Test
make smoke
```

---

## 3. Pull Request Standards

- Ensure all new features have companion unit tests in `tests/`.
- Ensure schema updates reflect in `bigquery/schemas/` and are validated by `ci_smoke_test.py`.
- Terraform modifications must pass `terraform validate` and follow the least-privilege IAM principle.
