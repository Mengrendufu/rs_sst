# rs_sst

`rs_sst` is a minimal `#![no_std]` crate for SST-style active object primitives.

It intentionally stays small: event headers, event references, task references, task startup delegation, time events, and a tiny kernel container for ticking time events. Platform-specific queues, threads, allocation policy, and shutdown behavior belong in a port crate or application runtime.

## Design Boundaries

- `rs_sst` is `no_std` and has no dependency on an OS, allocator, UI, BSP, or application module.
- `SST_Evt` is the shared event header. Concrete application events embed it and implement `SST_EvtPayload`.
- `SST_EvtRef` is a move-owned event handle used across queues and event bridges.
- Pooled event storage is provided by the port through `SST_EvtPool`.
- `SST_TaskRef` only defines event posting; queue capacity, blocking policy, and failure handling are port decisions.
- `SST_TimeEvt` posts static events through a task reference when tick counters expire.

## Event Ownership

The owner of an `SST_EvtRef` must explicitly release it when the event is consumed, rejected, or dropped without forwarding:

```rust
rs_sst::SST_evtGc(evt);
```

Successful post transfers ownership to the target queue or bridge. Dequeue transfers ownership to the receiver. `Drop` recycles pooled events as a leak fallback, but normal code should call `SST_evtGc` at the ownership boundary.

## Naming

Public identifiers use QP/C-style SST prefixes, such as `SST_Evt`, `SST_evtStatic`, `SST_evtPooled`, `SST_evtGc`, `SST_Task`, and `SST_TimeEvt`.

## Verification

Run the crate tests with:

```sh
cargo test
```

## License

This project is licensed under the Do What The Fuck You Want To Public License, Version 2. See `LICENSE`.
