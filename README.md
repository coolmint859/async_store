# async-store

A lightweight, TTL-based, async resource storage and lifecycle handler built on top of tokio.

## Features
- Easily request resources to be created and stored with built in idempotency and retry logic
- Deterministic resource state tracking via an explicit sync call
- Uses a MPSC channel to drive resource updates
- Resources are stored in an internal `HashMap` for O(1) lookups
- Support for any kind of background work (io or cpu bound) through the use of futures
- Automatic TTL garbage collection based on resource access
- Automatic and configurable thread and failure timeouts
- Custom errors for failed tasks

### Limitations

- The `ResourceHandler` is not thread safe; it relies on the main thread to drive MPSC synchronization
- Resource synchronization has O(n) time complexity, where n is the number of resources
- Assumes resources to be unrelated to eachother except in their type

### Future Features
- Double-buffered resource updates (Old resources are available right up until the new one is ready at the next `sync()` call)
- Batching multiple similar tasks to run on the same worker thread

## What is this for?
- Custom lightweight game or graphics engines
- Procedural content generation
- Other real time systems that are primarily driven by the main thread

## Quick start

Add this to your `Cargo.toml`:

```toml
[dependencies]
async-store = "0.6.1"
```

### Simple Example Usage
Here is an example of running a task that resolves with the integer `42`, and then is stored for later use. In a real world use case, the worker thread would likely do more complex work.
```rust
use std::time::Duration;
use tokio::time::sleep;

use async_store::{HoldPolicy, TaskConfig, ResourceHandler, Task};

#[tokio::main]
pub async fn main() {
    // The second `String` represents the error type
    let mut handler = ResourceHandler::<String, i32, String>::new();    
    let key = String::from("unique_key");

    // A `TaskConfig` can be created with a `HoldPolicy`. 
    // This determines how long the resource created from a task will be kept before being removed after being accessed.
    let config = TaskConfig::new(
        HoldPolicy::WithDuration(Duration::from_secs(3))
    );
    
    // Request a cpu-bound task to run and store result in a handler.
    handler.request(key.clone(), Task::cpu_bound(config, async {
        // You would do likely do some more complicated work here

        Ok(42)
    }));

    // In a real world use case, sync() would typically be called every frame or update tick.
    sleep(Duration::from_millis(100)).await;
    handler.sync();

    // Calling get() here marks the resource as accessed, resetting it's hold time
    if let Some(rsc) = handler.get(&key) {
        println!("{}", rsc);
    }

    // Three seconds pass before the resource is accessed again, so sync() will remove the resource automatically. 
    // This is because the hold policy was set to expire the resource after three seconds.
    // If you want to keep the resource until you manually remove it, use `HoldPolicy::Indefinite` instead.
    sleep(Duration::from_secs(3)).await;
    handler.sync();

    // Calling get() will now return `None` because the resource was removed from the handler as per the hold policy.
    if let None = handler.get(&key) {
        println!("Resource has expired and was removed from the handler.");
    }
}
```

# How it Works

At the core of `async-store` are two primary types: `Task`s and `ResourceHandler`s.

## Tasks

A `Task` is a wrapper over a `Future` and runs the `tokio` thread that a resource is constructed in. It's designed to work exclusively with a `ResourceHandler`. Tasks do not run until passed into `ResourceHandler::request()`.

### Task Types

A `Task` comes in two flavors: *io-bound* or *cpu-bound*. Io-bound tasks run on `tokio`'s core thread pool, and cpu-bound tasks run on `tokio`'s blocking thread pool. To understand why there is a distinction, see the [tokio docs](https://docs.rs/tokio/latest/tokio/).

### Hold Policies (TTL)

A `HoldPolicy` determines how long a resource stays available once the `Task` completes. There are two variants: 
- `Indefinite` - The resource persists indefinitely unless manually removed. This does not apply if the `Task` failed.
- `WithDuration` - The resource will stay available for the specified duration since it was last accessed. Resources are considered "accessed" when `get()` or `mark_accessed()` is called on the `ResourceHandler` that runs the `Task`.

### Task Configs 

Along with a resource's `HoldPolicy`, `Task`s can be configured with a thread timeout, failed timeout, and max retry limit. These can be used to override the default values set on a `ResourceHandler` for that specific task. In most cases the default values are sufficient, so the constructor for a TaskConfig only takes in a `HoldPolicy`. You can create a `TaskConfig` using either the builder pattern or via a struct literal.

## ResourceHandlers

A `ResourceHandler` is the data structure that stores a resource created from a `Task`. Resources are stored internally in a `HashMap` for O(1) lookups.

`ResourceHandler`s are not thread safe and should only be used on the main thread or in isolated contexts. 

### Resource States and Lifecycles
Resources transition between three primary states:
- **Pending** - the `Task` is actively running on a worker thread. These will timeout if they take too long. To configure this behavior, call `set_thread_tmt()` or `with_thread_tmt()` on the `ResourceHandler`. You can also configure it for the `Task` itself through the `TaskConfig` struct.
- **Ready** - the `Task` completed successfully and the resource is ready to use. Resources will be removed automatically if they are not accessed based on their `HoldPolicy`. If the policy is set to `HoldPolicy::Indefinite`, this rule does not apply.
- **Failed** - the `Task` failed to complete, panicked, or timed out. Failed resources will be removed after some time. To configure this behavior, call `set_failed_tmt()` or `with_failed_tmt()` on the `ResourceHandler`.  You can also configure it for the `Task` itself through the `TaskConfig` struct. If set to `None`, the failed resource will persist unless a retry is requested or is manually removed.

To determine which state a resource is in, you can also call the `is_*()` methods on the `ResourceHandler`, or pattern match by calling `get_status_of()` or `status_of_all()`. 

### Requesting Resources

There are two ways to request a resource with a `ResourceHandler`:
- calling `request()` or `get_or_request()`, providing it with a `Task`. `get_or_request()` will return a reference to the resource if available.
- calling `store()`, providing it with an already completed resource.

`request()` and `get_or_request()` are idempotent; calling them more than once will not spawn a new worker thread. However, calling either of them will result in a retry under the following conditions: 
1) The resource already exists under the same key and is currently in the failed state.
2) The resource's retry count does not exceed the max retry count *OR*
3) Either the `ResourceHandler` or the `Task` has no max retry limit set.

Note that the `Task`'s configuration will override the `ResourceHandler`'s. E.g. if the `ResourceHandler` has a retry limit set but the `Task`'s is set to `None`, the `Task` can be retied indefinitely (Unless subsequent `Task`s are configured otherwise).

In the case the retry limit is breached for a resource request, the resource will remain in the failed state until removed (either automatically or manually), and no worker thread will spawn. To allow retries again, call `reset_retries()` on the `ResourceHandler`, or configure a subsequent `Task` with a higher limit or none at all.

### Accessing Resources

Once available, resources can be retrieved by calling `get()` or `peek()`. The main difference is that `get()` will mark the resource as accessed, while `peek()` does not. Accessing a resource resets it's hold time. This means that if the resource has a duration set for it's `HoldPolicy`, `peek()` will only provide access to the resource within the window the duration defines, after which the resource will be removed. `get()` on the other hand will always provide the resource unless it's hold time expires naturally at the next call to `sync()`.

You can also call `get_with_result()` or `peek_with_result()` if you want more fine grained control over how to handle unavailable resources.

There are several helper methods for running simple closures on resources or for bulk actions, such as `apply_if_ready()` or `peek_for_each_ready()`. For a list of all methods you can call, see the [docs](https://docs.rs/async-store/latest/async_store).

### Thread Synchronization

`ResourceHandler`s avoid locks through the use of a MPSC channel. Because of this, **`sync()` should be called regularly** on the `ResourceHandler`, typically once per frame or update tick. This method drains the mpsc channel, processes completed tasks, and updates the internal resource map. Forgetting to call this method **may result in resources being stuck in the pending state**, remaining in the MPSC channel and never finding it's way to the owning context.

`sync()` also returns a vector of `SyncResult`s, an enum of two variants: `Ready`, and `Failed`. Both variants contain the key to the resource that the state corresponds to. You can use this to do extra work on requested resources after it reaches the main thread.

## Feedback

This is the first crate I've ever published. If you have any questions, feature requests, or issues you would like to see fixed, please open a discussion on the [GitHub repository](https://github.com/coolmint859/async_store/discussions) for the project!

## License

This project is licensed under:

- MIT license ([LICENSE-MIT](LICENSE) or http://opensource.org)
