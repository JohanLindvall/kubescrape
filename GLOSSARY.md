# kubescrape

kubescrape serves Kubernetes metadata and collects node telemetry. This glossary
fixes the words the project uses for its own concepts.

## Language

### Log files

**Incomplete archive**:
A compressed log file whose stream ends before its end marker, usually because
it is still being written. Its remainder may still arrive.
_Avoid_: Truncated archive, partial archive

**Corrupt archive**:
A compressed log file whose stream cannot be decoded for any reason other than
ending early. Its remainder is lost.
_Avoid_: Broken archive, bad archive

**Commit frontier**:
The position in a log file before which every line has been delivered,
deliberately skipped, or counted as lost.
_Avoid_: Committed offset, watermark, checkpoint

### Traces

**Internal hop**:
The forwarding of spans from the trace-tier shard that received them to the
shard that owns their trace.
