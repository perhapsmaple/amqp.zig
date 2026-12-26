# Vendored protocol definition

`amqp-rabbitmq-0.9.1.json` is an unmodified copy of
[`deps/rabbitmq_codegen/amqp-rabbitmq-0.9.1.json`](https://github.com/rabbitmq/rabbitmq-server/blob/2efa0c5003d9d19567893c6e6d8a8fc809896bb4/deps/rabbitmq_codegen/amqp-rabbitmq-0.9.1.json)
from rabbitmq-server. Its license is in the `"copyright"` field, which must be
kept.

To update it, copy the new file, change the commit in the link above, and run
`zig build codegen`.
