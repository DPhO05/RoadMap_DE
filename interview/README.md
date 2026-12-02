# Job Market Data Platform (Personal Project: Proposal & Solution Architecture)

**Role:** AWS Data Engineer (solo project)

**Status:** High-level design, draft v0.5 (2 December 2026). The AWS region and the detailed implementation are not chosen yet, and no code has been written.

![Job Market Data Platform HLD](job_market_hld.png)

## Overview

Designed the high-level architecture of an AWS cloud-native data platform that collects job postings from several public sources into one lakehouse and warehouse. The platform serves job-market analytics and an AI agent that matches a CV or job description to open jobs. Personal data stays out of the analytics and AI layers.

## Responsibilities

### Data Platform Architecture

- Designed a medallion architecture with four layers: raw pages on Amazon S3, Bronze and Silver as Apache Iceberg tables on S3, and Gold in Amazon Redshift Serverless.
- Kept raw pages immutable, so a parser fix can be replayed from Raw without crawling the sites again.
- Let Redshift read Silver in place instead of copying it, so Gold holds only analytics tables and summaries with no personal data.
- Placed only Redshift inside a VPC with no NAT gateway, which avoids the hourly NAT cost.

### Ingestion and Orchestration

- Designed an AWS Lambda crawler that fetches public job pages and stores them unchanged, keeping fetching separate from parsing.
- Planned lawful and polite collection: the crawler respects `robots.txt` and sends at most 1 request per second per domain. LinkedIn data comes from a public Kaggle dataset instead of crawling.
- Split orchestration into two AWS Step Functions state machines: one crawl run per source, and one daily ETL run that reads only complete raw data. Amazon EventBridge Scheduler starts both runs and a scheduled report.
- Defined AWS Glue Spark ETL jobs that load Raw into Bronze, then parse, clean, standardise and mask personal data into Silver with change history.

### Serving and AI

- Designed SQL access for analysts through Redshift for Gold and Amazon Athena for ad-hoc queries on non-personal Silver columns.
- Designed a job-matching agent on AWS Lambda that calls Amazon Bedrock models and searches job documents in Amazon Bedrock Knowledge Bases, with Amazon S3 Vectors as the vector store. The agent does not store CVs.
- Limited the agent endpoint to signed-in callers over HTTPS.
- Added a scheduled Lambda report that reads Gold and emails a summary through Amazon SNS.

### Security and Governance

- Defined the access model with one IAM role per workload and least privilege, plus AWS Lake Formation table and column permissions with personal-data columns tagged.
- Centralised table definitions in the AWS Glue Data Catalog and encrypted stored data with AWS KMS keys.
- Added AWS Glue Data Quality rules that run during ETL.

### Operations and DevOps

- Defined all infrastructure as code with AWS CDK on AWS CloudFormation, deployed from GitHub Actions with short-lived credentials and no stored keys.
- Planned monitoring with Amazon CloudWatch logs, metrics and alarms, EventBridge rules for job and workflow failures, SNS email alerts and AWS Budgets cost alerts.

## Technologies Used

- **Data Platform:** Amazon S3, Apache Iceberg, AWS Glue (Spark ETL, Data Catalog, Data Quality), Amazon Redshift Serverless, Amazon Athena
- **Orchestration and Compute:** AWS Step Functions, Amazon EventBridge Scheduler, AWS Lambda
- **AI:** Amazon Bedrock, Amazon Bedrock Knowledge Bases, Amazon S3 Vectors
- **Security and Governance:** AWS Lake Formation, AWS IAM, AWS KMS, Amazon VPC
- **Operations:** Amazon CloudWatch, Amazon EventBridge, Amazon SNS, AWS Budgets
- **Infrastructure as Code:** AWS CDK, AWS CloudFormation, GitHub Actions
