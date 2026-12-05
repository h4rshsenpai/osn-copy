# courseproject

## Requirements

- A C compiler that supports C23 (GCC 14+ or Clang 18+)
- [Meson](https://mesonbuild.com/) and [Ninja](https://ninja-build.org/)

On Fedora:

```sh
sudo dnf install gcc meson ninja-build
```

On Ubuntu/Debian:

```sh
sudo apt install build-essential meson ninja-build
```

## Building

Run these from the **repository root**, not from inside `build/`:

```sh
meson setup build        # one-time: configures the build directory
meson compile -C build   # or: ninja -C build
```

This creates two binaries: `build/scheduler` and `build/client`.

After editing source files, just run `meson compile -C build` again.
You only need to run `meson setup` again if the `build/` directory is deleted.

> If `build/` exists but has no `build.ninja` in it, it was never configured.
> Delete it and run `meson setup build` again from the repo root.

## Running

Open two terminals.

**Terminal 1: start the scheduler**

```sh
./build/scheduler <port> <FIFO|PRIORITY>
# example:
./build/scheduler 4242 FIFO
```

The scheduler opens a TCP listener on `<port>` and answers discovery requests on UDP port `9999`.

**Terminal 2: start the client**

```sh
./build/client
```

The client doesn't take any arguments yet. It broadcasts a discovery packet on UDP port `9999`,
reads the scheduler's address and port from the reply, and then connects over TCP.


