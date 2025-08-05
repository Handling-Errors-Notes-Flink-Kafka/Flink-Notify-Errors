# Flink Notify Errors
Flink Notify Errors helps solve common problems when reviewing logs and monitoring Flink jobs:

## ? Key Features
- Handle expired logs: Supports cases where logs can no longer be viewed due to expiration.

- Customizable notifications: Send alerts via pluggable NotificationSender implementations (e.g., chat apps, phone-friendly viewers).

- Job state monitoring: Detects and reports job status changes such as new jobs, disabled jobs, and job failures.

- Change-based notifications: Only sends alerts when there are actual log or state changes, reducing spam.

- Configurable scan intervals: Adjust how often the system checks for updates (in minutes).

- Precise error extraction: Extracts root causes directly from stack traces, especially lines starting with Caused by.

- Split logs by job: Each job's error log is separated in notifications to help fit systems with per-job alert formatting.

- Checkpoint failure detection: Warns when a job shows repeated checkpoint retry attempts.

## ? Quick Start
```
git clone https://github.com/Handling-Errors-Notes-Flink-Kafka/Flink-Notify-Errors.git

```
Open the project.

Modify:
```
arrURL: your Flink job URLs

TIME_OUT: the scanning interval (in minutes)

```

Run the application.

## Example log
```
Mock notify: http://localhost:8081 Job: com-app code:hknu348h8u3493fj93hf FAILED
Mock notify: Caused by: org.apache.flink.runtime.io.network.netty.exception.RemoteTransportException: Connection unexpectedly closed by remote task manager '/localhost:10511'. This might indicate that the remote task manager was lost.
```