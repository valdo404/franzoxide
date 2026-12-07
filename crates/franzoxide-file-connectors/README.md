# franzoxide-file-connectors

`FileStreamSource` and `FileStreamSink`, the reference connectors of Kafka
Connect, on the Franzoxide SDK. Same configuration keys (`file`, `topic`,
`topics`, `batch.size`) and same source offsets (`{"filename": ...}` →
`{"position": ...}`), so offsets written by the Java connector are reused.

They are built into the `franzoxide` worker, and the `franzoxide-file-connectors`
binary serves them as an out-of-process gRPC plugin, which the integration
tests use to check that both transports behave the same.

```json
{
  "name": "file-sink",
  "config": {
    "connector.class": "FileStreamSink",
    "topics": "orders",
    "file": "/tmp/orders.txt"
  }
}
```
