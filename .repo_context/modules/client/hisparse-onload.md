# HiSparse Onload Client Library

Standalone client-side library for the "HiSparse onboarded onto DataSystem" work: the protocol reference,
the transfer operators and the completion queue that the vLLM and SGLang adapters rely on. It does not link
the DataSystem worker; it is the executable contract that the real worker integration must reproduce.

## Scope

- Path(s): `client/hisparse_onload/`
- Why this module exists: the inference adapters need one implementation of page residency (resolve, prefetch,
  leases, commit, conditional publication), of row and block transfers for linear and compressed KV layouts,
  and of a lock-free completion hand-off, before the DataSystem worker side exists.
- Primary source files to verify against: `include/hisparse_onload/{status,layout,transfer,compact,store,queue,c_api}.h`,
  `src/*.cc`, `kernels/*.cu`, `kernels/addressing.cuh`, `python/yr/datasystem/hisparse_onload/*.py`.

## Build and test

- `make -C client/hisparse_onload test` builds `build/libhisparse_onload.so` and runs the unit tests (ARM64, g++,
  no CMake, no gtest required). `make bench` builds the queue micro-benchmark.
- `python3 -m unittest discover -s client/hisparse_onload/pytests` exercises the ctypes backend and the operator
  parity against the numpy oracle.
- `client/hisparse_onload/CMakeLists.txt` and `BUILD.bazel` describe the same library for the other build systems;
  the top-level CMake and Bazel configurations do not include this directory yet.
- The CUDA kernels are not compiled in the development environment. `tests/real_env/test_kernels_gpu.py` builds
  them with nvcc on a GPU host and compares each path with the host reference byte for byte.
- `client/hisparse_onload/tests/real_env/datasystem_baseline.py` reports which client interfaces a checkout or a
  running worker offers. The test hosts pin DataSystem at `abbfde3b6`, whose client differs from the current tree
  in a few arguments; integration code adapts at run time as the workspace document `版本基线与兼容性` states.

## Responsibilities

- Verified: byte layout addressing shared by the host reference and the device kernels (`layout.h`), plan validation
  and the reference row gather and block write, stable compaction of segmented and masked plans, the page store
  protocol with two-level references, eviction, spill, restart and idempotent commit, the MPMC completion queue with
  parked-only futex wakes and thread pinning, and the profiling switch.
- Verified: the ctypes binding reproduces the operator results and the store protocol from Python.
- Verified: a DataSystem worker as the backing of finished pages (`datasystem_source.py`, store option
  `externalBacking`). A page the store does not hold is declared at the worker, lands in the window as a
  completed transfer and is read again after eviction, so nothing stays in the process beyond the window; a
  page finished here goes to the worker first. The worker calls follow the client of the deployed DataSystem
  version. They are exercised with an in-memory stand-in.
- Pending verification: the CUDA kernels (differential and micro-benchmark on a 4090D), the two-host page fetch
  over URMA, and the source against a running DataSystem worker.

## Companion Docs

- Design and test plan: `docs/hisparse-onload-on-datasystem-*.md` in the workspace that contains this repository.
- Matching metadata JSON: none yet; the directory is a client-side library without a persisted format.
- Matching `design.md`: the workspace design documents above serve this purpose.
- Matching feature playbook: omitted; the real-environment test scripts under `tests/real_env` carry the workflow.

## Module Boundary Assessment

- Canonical module boundary: everything an inference framework adapter needs from DataSystem, expressed through
  the C API and the Python SDK. The adapters themselves live in the vLLM and SGLang repositories.
- Candidate sibling submodules considered: the device kernels. They stay inside this module because they share
  `layout.h` with the host reference and must move identical bytes.
- The reference store keeps page bytes in its own memory and materializes remote pages through a transfer hook. A
  real transport (URMA) and the real worker attach behind that hook without changing the adapters.
