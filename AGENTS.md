# Titan

Titan is an experimental Rust transport for small, ordered messages on Linux.

## Architecture

- `titan` exposes the application API and selects the transport backend.
- `titan-node` owns topology, deployment, scheduling and node lifecycle.
- `titan-protocol` owns wire formats and deterministic protocol logic. Pass in time and I/O results.
- `titan-udp` handles Linux sockets and readiness. Document bounds, provenance and aliasing for unsafe conversions.
- `titan-ipc` handles iceoryx2 ports, scoped loans and sample validation.
- `titan-lab` owns the CLI, simulator and benchmarks. Keep it out of production dependencies.

### Before implementing a component

1. What does it assume about its inputs, callers and dependencies?
2. Which assumptions come from the delivery contract and which are experimental?
3. If measurements overturn a choice, which components would have to change?
4. Which module should own that choice, and what do callers need to know?

Keep experimental choices local. Prefer a private function or module when
it suffices. Introduce a trait when a concrete use case needs one.

## Domain modelling

Choose the simplest type that meets current requirements.

1. Use a newtype if the existing type lacks a required invariant, as with a
   power-of-two `WindowSize`, or if mixing up valid values poses a serious risk.
   Judge that risk at actual call sites by likelihood, impact and ease of detection.
2. Try substituting the underlying type at each use. Use an alias if you lose
   meaning or repeat a complex type. `ClientId` shows that publishers and readers
   share one ID space. Aliases add no type safety.
3. Otherwise use the existing type directly. In `burst_size: NonZeroU32`, the
   field name explains the role and the type enforces the constraint.

- Parse at the boundary. Share checks between Serde and Rust constructors.
  Keep structural rules in `Topology` and operational limits in `Deployment`.
- Expose plain data. Keep fields private when mutation could break an invariant
  and add accessors only for values callers need.

## Rust and functional programming

- Keep domain logic deterministic. Pass configuration, time and I/O results
  as inputs and keep I/O at the boundaries.
- Group related values in product types (structs or tuples). Name fields when
  positions obscure meaning. Match sum types (enums) exhaustively.
- Prefer total functions. Use `Option` for absence and `Result` with typed errors
  for failure. Reserve `expect` for proven invariants and explain the guarantee.
- Compose small functions with `?` and iterators where that clarifies data flow.
  Keep a loop when it offers the same guarantees and is easier to reason about.
- Avoid storing both a derived value and the inputs needed to compute it.
- Document public APIs and name units explicitly, as in `memory_bytes` and `rate_mbps`.
- Add dependencies and features when needed. Inherit shared dependencies from
  `[workspace.dependencies]`.
- Keep changes small and focused. Use Conventional Commits such as
  `feat(node): validate deployment limits`.

## Systems programming

- Check resource arithmetic and preallocate buffers before activation.
  Keep the steady-state message path free of allocations.
- Give mutable transport state one owner. Bound work per turn. If a reader
  stalls, apply backpressure to its route and keep other routes on the socket moving.
- Measure before optimizing. Compare one change at a time under equivalent
  workloads, delivery guarantees and CPU budgets.

## Testing

- Name tests `given_…_when_…_then_…`. Separate the three phases with blank lines.
- Build fixtures with Rust types. Use TOML when testing manifest parsing.
- Test both sides of limits and check the specific error returned on failure.

## Verification

Run the relevant target while iterating, for example `cargo test --locked -p titan-node --test deployment`.
Before finishing Rust changes, run these checks from the workspace root.

```sh
cargo fmt --all -- --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --locked --no-deps
```
