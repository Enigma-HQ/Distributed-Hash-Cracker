# Distributed Hash Cracker
Final Project for 040103403 - Distributed and Parallel Systems

# Usage
## Server Setup

Run /coordinator/CoordinatorMain.java with the following arguments:

```
java /coordinator/CoordinatorMain.java <port> <targetHash> <charset> <passwordLength> [initialChunkSize]

```
The coordinator will begin sending chunks to connected workers automatically.

## Websockets Server Setup

To connect any device / worker over websockets, run the python server:

```python
python web/server.py
```
And visit the webapp on any browser on such device, the server will communicate with the workers via Websockets and will act as a translation layer between them and the java base program using the same networking protocol.

At the moment, the websocket based client implementation limits the number of threads to 2.

## Client Setup

Run /worker/WorkerMain.java with the following arguments:

```
java /worker/WorkerMain.java <coordinatorIp> <port> <workerId> <threads>
```

## Output
The server will report when a password is found, alongside with the corresponding worker.