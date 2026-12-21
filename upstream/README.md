# Protocol reference

The files in `v3.7.0` come from [etcd v3.7.0](https://github.com/etcd-io/etcd/tree/v3.7.0).
They are distributed under the Apache License 2.0.

Run `node scripts/generate-proto.mjs` to produce the runtime schemas in
`proto/`. The generator removes HTTP and version annotations while preserving
message fields, wire numbers, and service definitions.

The package build also writes `proto/etcd-v3.protoset` for tools that consume
protobuf descriptor sets.
