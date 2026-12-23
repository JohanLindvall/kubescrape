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
