## Code guidelines

- All functions should be like 
```
type name(...) {

}
```
- Use `#pragma once` at the top of each header.
- Follow project structure strictly.
- Clean commit messages.
- Keep AI usage minimal.
- Always work on a separate branch, not on main.
- Create a PR, never merge directly.

Project structure (subject to change):

/build
    scheduler
    worker
    client
/src
    /scheduler
    /worker
    /client
/include
    utils.h
    /scheduler
    /worker
    /client
Makefile

src can have both .c and .h files. Only shared .h files in include. (Pitchfork layout)

# Milestone 1

## Phase 1: Interfaces

Agreement on interfaces of each module in Section 2. Section 2 provides overview with details in further sections. Basic implementation of program startup and command parsing + argument fetching. No implementation.

Initial division:

Sumanyu: Scheduler
Rangraj: Worker
Sanyam: Client

## Phase 2: Implemenation

Exact details for each submodule are there in Sections 3, 4, 5. So implementation needs to follow them.

## Phase 3: Testing

To be continued....