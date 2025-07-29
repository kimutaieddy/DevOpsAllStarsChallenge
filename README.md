

# DevOps All Stars Challenge – Detailed Documentation

## Overview

This repository contains multiple projects and infrastructure components for sports data analytics and APIs, leveraging containerization, AWS services, and event-driven architectures. The main components are:

- **containerized-sports-api**: A Flask-based API to fetch and serve NFL schedules using SerpAPI.
- **Event-driven architecture**: An AWS Lambda-based solution to fetch NBA game data and publish updates to SNS.
- **NBADataLake**: Scripts and policies to automate the creation and management of a data lake for NBA analytics using AWS S3, Glue, and Athena.

The repository also includes various IAM and SNS policy files to support secure and automated cloud operations.

---

## Repository Structure

```
DevOpsAllStarsChallenge/
│
├── containerized-sports-api/
│   ├── app.py
│   ├── Dockerfile
│   ├── requirements.txt
│   └── policies/
│       ├── role_policiy.json
│       └── trust-policy.json
│
├── Event-driven architecture/
│   ├── src/
│   │   └── allstar.py
│   └── Policies/
│       └── sns_policy.json
│
├── NBADataLake/
│   ├── src/
│   │   ├── data-lake.py
│   │   └── delete.py
│   ├── policies/
│   │   ├── IAM_Role_NBA_Trust_policy.json
│   │   └── IAM_Roletrust-policy.json
│   └── Readme.md
│
└── ... (devcontainer, .github, etc.)
```

---

## 1. containerized-sports-api

### Purpose
A Flask REST API that fetches the NFL schedule from SerpAPI and returns it as JSON. Designed to be run in a Docker container.

### Main Files
- **app.py**: Flask application with endpoints:
  - `/` – Welcome message
  - `/sports` – Returns NFL schedule as JSON (requires `SPORTS_API_KEY` environment variable)
- **Dockerfile**: Containerizes the Flask app for deployment.
- **requirements.txt**: Python dependencies (`Flask`, `requests`).
- **policies/**: Contains IAM role and trust policy JSONs for AWS integration.

### Usage
1. **Set the environment variable** `SPORTS_API_KEY` with your SerpAPI key.
2. **Build and run with Docker:**
   ```bash
   docker build -t sports-api .
   docker run -e SPORTS_API_KEY=your_key -p 8080:8080 sports-api
   ```
3. **Endpoints:**
   - `GET /` – Health check
   - `GET /sports` – NFL schedule as JSON

### Policies
- **role_policiy.json**: (empty or to be defined) – Intended for AWS IAM role permissions.
- **trust-policy.json**: Allows STS AssumeRole for specified principals (currently empty principal).

---

## 2. Event-driven architecture

### Purpose
Automates NBA game updates using an AWS Lambda function that fetches NBA data and publishes formatted updates to an SNS topic.

### Main Files
- **src/allstar.py**: Lambda handler script. Fetches NBA games from SportsData.io, formats the data, and publishes to SNS.
- **Policies/sns_policy.json**: Grants permission to publish to a specific SNS topic.

### Usage
1. **Environment Variables Required:**
   - `NBA_API_KEY`: SportsData.io API key
   - `SNS_TOPIC_ARN`: ARN of the SNS topic to publish updates
2. **Deploy as AWS Lambda** with appropriate IAM permissions (see policy files).
3. **Functionality:**
   - Fetches NBA games for the current day
   - Formats game status, scores, and details
   - Publishes a summary message to SNS

### Policies
- **sns_policy.json**: Allows `sns:Publish` to the specified SNS topic.

---

## 3. NBADataLake

### Purpose
Automates the creation and management of a data lake for NBA analytics using AWS S3, Glue, and Athena.

### Main Files
- **src/data-lake.py**: Main script to set up the data lake:
  - Creates S3 bucket
  - Fetches NBA data from SportsData.io
  - Uploads data to S3
  - Creates Glue database and table
  - Configures Athena for querying
- **src/delete.py**: Script to delete all created AWS resources (S3 bucket, Glue database/tables, Athena results).
- **policies/IAM_Role_NBA_Trust_policy.json**: Trust policy for Glue, Athena, and S3 service roles.
- **policies/IAM_Roletrust-policy.json**: (empty or to be defined) – Intended for IAM role trust relationships.
- **Readme.md**: Additional documentation specific to the NBADataLake project.

### Usage
1. **Set up AWS credentials** (`aws configure`).
2. **Set environment variables** in a `.env` file:
   - `SPORTSDATAIO_API_KEY`: Your SportsData.io API key
   - `SPORTSDATAIO_NBA_ENDPOINT`: NBA data endpoint URL
3. **Run the data lake setup:**
   ```bash
   python src/data-lake.py
   ```
4. **To delete resources:**
   ```bash
   python src/delete.py
   ```

### Policies
- **IAM_Role_NBA_Trust_policy.json**: Allows Glue, Athena, and S3 to assume the role for data lake operations.

---

## 4. Policy Files

- **role_policiy.json, trust-policy.json, IAM_Role_NBA_Trust_policy.json, IAM_Roletrust-policy.json, sns_policy.json**
  - These JSON files define IAM roles, trust relationships, and permissions for AWS services (Lambda, Glue, Athena, S3, SNS).
  - Update the ARNs and principals as needed for your AWS account and deployment.

---

## Prerequisites
- Python 3.9+
- Docker (for containerized-sports-api)
- AWS CLI configured with appropriate permissions
- SportsData.io account and API key
- (Optional) SerpAPI account and API key for NFL schedule

---

## Contribution & Maintenance
- Update policy files with your AWS account details as needed.
- Extend or modify the Flask API and Lambda functions for additional sports or analytics.
- Ensure all secrets and API keys are managed securely (e.g., environment variables, AWS Secrets Manager).

---

## License
Specify your license here.

---

## Contact
For questions or support, contact the repository maintainer.
