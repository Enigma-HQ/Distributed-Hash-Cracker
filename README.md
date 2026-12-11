# Distributed Hash Cracker
Final Project for 040103403 - Distributed and Parallel Systems

# Usage
## Server Setup

Run /coordinator/CoordinatorMain.java with the following arguments:

```
java /coordinator/CoordinatorMain.java <port> <targetHash> <charset> <passwordLength> [initialChunkSize]

```
The coordinator will begin sending chunks to connected workers automatically.

## Client Setup

Run /worker/WorkerMain.java with the following arguments:

```
java /worker/WorkerMain.java <coordinatorIp> <port> <workerId> <threads>
```

## Output
The server will report when a password is found, alongside with the corresponding worker.