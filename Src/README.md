# OS-Level Chat Server with Thread Pools

A multi‑client chat server in C demonstrating **thread pools**, **mutexes**, **semaphores**, and **socket‑based IPC**.

## OS Concepts Implemented
- Thread pool (pthreads)
- Task queue with producer‑consumer
- Mutex locks (client list, rooms)
- Counting semaphore (connection limit)
- `select()` event loop
- File I/O logging

## Features
- Thread pool (default 10 workers)
- Multiple chat rooms with join/leave
- Public & private messaging
- User authentication (auto‑register)
- Connection limiting (semaphore)
- Rate limiting per client
- Coloured terminal output
- Logging to `logs/server.log` and per‑room logs

## Build & Run
```bash
make
./server
# In another terminal:
./client