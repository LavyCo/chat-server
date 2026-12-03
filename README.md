# Multi-Threaded Timed Job Queue (Delta Queue)

## Overview

An extension of `job-queue3.c` supporting delayed job scheduling and execution using a Delta Queue and multiple worker threads.

## Implementation

- Delta Queue with relative delays in milliseconds.
- Ready Queue for expired jobs.
- POSIX Timer using `timer_create()` and `timer_settime()`.
- Signal handling using `sigwait()`.
- Four worker threads synchronized using a mutex and semaphore.
- Graceful shutdown and memory cleanup.

## Project Files

| File | Description |
|---|---|
| `job-queue3.c` | Main implementation |
| `deltaq.h` | Shared definitions |
| `test_deltaq.c` | Test cases |
| `Makefile` | Build and run |

## Build and Run

- `make` – Compile.
- `make run` – Run tests.
- `make clean` – Remove executable.

## Test Results

| Test ID | Category | Scenario & Setup | Expected Behavior / Pass Criteria | Result |
|---|---|---|---|---|
| TC-1.1 | Delta Ordering | Ascending delays | Deltas: 100, 150, 250 ms | PASS |
| TC-1.2 | Delta Ordering | Out-of-order and tied delays | Deltas: 100, 0, 150, 150 ms | PASS |
| TC-1.3 | Delta Ordering | Zero delay | Immediate release | PASS |
| TC-2.1 | Time & Expiration | Advance 250 ms | Three jobs released, 350 ms remaining | PASS |
| TC-2.2 | Time & Expiration | 50 ms steps | No premature release | PASS |
| TC-2.3 | Time & Expiration | Empty queue | No invalid execution | PASS |
| TC-3.1 | Worker Sync | 4 workers, 500 jobs | 500 completed, no duplicates or early executions | PASS |
| TC-3.2 | Worker Sync | Worker waiting | Blocking and wakeup | PASS |
| TC-3.3 | Shutdown | Pending, ready and active jobs | Clean thread termination | PASS |

All nine built-in tests passed on the Linux VM.

TC-1 and TC-2 use simulated time. AddressSanitizer was blocked by a missing library, and ThreadSanitizer was not tested.
