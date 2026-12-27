#![allow(missing_docs)]

#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
mod unix_benches {
    use criterion::{
        criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, Throughput,
    };
    use starpipe::DrainController;
    use std::hint::black_box;
    use std::io::Write;
    use std::os::unix::net::UnixStream;
    use std::thread;
    use std::time::Duration;

    const CHUNK_SIZE: usize = 256 * 1024;
    const MB: usize = 1024 * 1024;

    fn write_bytes(mut writer: UnixStream, total: usize) {
        let chunk = vec![0x5au8; CHUNK_SIZE.min(total.max(1))];
        let mut remaining = total;
        while remaining > 0 {
            let n = remaining.min(chunk.len());
            if writer.write_all(&chunk[..n]).is_err() {
                break;
            }
            remaining -= n;
        }
    }

    fn drain_throughput(c: &mut Criterion) {
        let mut group = c.benchmark_group("drain_throughput");
        group.sample_size(10);
        group.measurement_time(Duration::from_secs(3));

        #[cfg(target_os = "macos")]
        let modes = [("observed", true), ("unobserved", false)];
        #[cfg(not(target_os = "macos"))]
        let modes = [("observed", true)];

        for &(label, observed) in &modes {
            for len in [MB, 100 * MB] {
                group.throughput(Throughput::Bytes(len as u64));
                let id = BenchmarkId::new(label, len);
                group.bench_with_input(id, &len, |b, &len| {
                    let controller = DrainController::with_observed(observed);
                    b.iter(|| {
                        let (reader, writer) = UnixStream::pair().unwrap();
                        let drain = controller.start(reader).unwrap();
                        let producer = thread::spawn(move || write_bytes(writer, len));
                        // Wait for the producer to write all bytes and close the pipe
                        // before calling `finish()`, otherwise `finish()` sees an empty
                        // non-blocking read and returns early.
                        producer.join().unwrap();
                        let out = drain.finish();
                        assert_eq!(out.len(), len);
                        black_box(out.len())
                    });
                });
            }
        }
        group.finish();
    }

    fn concurrent_drains(c: &mut Criterion) {
        let mut group = c.benchmark_group("concurrent_drains");
        group.sample_size(10);

        #[cfg(target_os = "macos")]
        let modes = [("observed", true), ("unobserved", false)];
        #[cfg(not(target_os = "macos"))]
        let modes = [("observed", true)];

        let payload_len = 16 * 1024;
        for &(label, observed) in &modes {
            for count in [1_usize, 10, 100] {
                let id = BenchmarkId::new(label, count);
                group.bench_with_input(id, &count, |b, &count| {
                    let controller = DrainController::with_observed(observed);
                    b.iter(|| {
                        let mut drains = Vec::with_capacity(count);
                        let mut writers = Vec::with_capacity(count);
                        for _ in 0..count {
                            let (reader, writer) = UnixStream::pair().unwrap();
                            drains.push(controller.start(reader).unwrap());
                            writers.push(writer);
                        }
                        let chunk = vec![0x33u8; payload_len];
                        for mut writer in writers {
                            writer.write_all(&chunk).unwrap();
                        }
                        let mut total = 0usize;
                        for drain in drains {
                            total += drain.finish().len();
                        }
                        black_box(total)
                    });
                });
            }
        }
        group.finish();
    }

    fn finish_latency(c: &mut Criterion) {
        let mut group = c.benchmark_group("finish_latency");

        #[cfg(target_os = "macos")]
        let modes = [("observed", true), ("unobserved", false)];
        #[cfg(not(target_os = "macos"))]
        let modes = [("observed", true)];

        for &(label, observed) in &modes {
            group.bench_function(BenchmarkId::new("closed_writer", label), |b| {
                let controller = DrainController::with_observed(observed);
                b.iter_batched(
                    || {
                        let (reader, mut writer) = UnixStream::pair().unwrap();
                        writer.write_all(b"tail-bytes").unwrap();
                        drop(writer);
                        controller.start(reader).unwrap()
                    },
                    |drain| black_box(drain.finish()),
                    BatchSize::PerIteration,
                );
            });

            #[cfg(target_os = "macos")]
            group.bench_function(BenchmarkId::new("inherited_writer", label), |b| {
                let controller = DrainController::with_observed(observed);
                b.iter_batched(
                    || {
                        let (reader, mut writer) = UnixStream::pair().unwrap();
                        writer.write_all(b"tail-bytes").unwrap();
                        let drain = controller.start(reader).unwrap();
                        (drain, writer)
                    },
                    |(drain, writer)| {
                        let out = black_box(drain.finish());
                        drop(writer);
                        out
                    },
                    BatchSize::PerIteration,
                );
            });
        }
        group.finish();
    }

    #[cfg(target_os = "macos")]
    fn set_observed_toggle(c: &mut Criterion) {
        use starpipe::DrainMode;
        use std::time::Instant;

        fn wait_for_mode(drain: &starpipe::ChildFdDrain, expected: DrainMode) {
            let deadline = Instant::now() + Duration::from_secs(2);
            while drain.mode() != expected && Instant::now() < deadline {
                thread::yield_now();
            }
            assert_eq!(drain.mode(), expected);
        }

        let mut group = c.benchmark_group("set_observed");
        group.sample_size(20);
        group.measurement_time(Duration::from_secs(2));
        group.bench_function("promote_to_dedicated", |b| {
            let controller = DrainController::with_observed(false);
            let (reader, _writer) = UnixStream::pair().unwrap();
            let drain = controller.start(reader).unwrap();
            wait_for_mode(&drain, DrainMode::Shared);
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let start = Instant::now();
                    controller.set_observed(true);
                    wait_for_mode(&drain, DrainMode::Dedicated);
                    total += start.elapsed();
                    controller.set_observed(false);
                    wait_for_mode(&drain, DrainMode::Shared);
                }
                total
            });
            drop(_writer);
            let _ = drain.finish();
        });

        group.bench_function("demote_to_shared", |b| {
            let controller = DrainController::with_observed(true);
            let (reader, _writer) = UnixStream::pair().unwrap();
            let drain = controller.start(reader).unwrap();
            wait_for_mode(&drain, DrainMode::Dedicated);
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let start = Instant::now();
                    controller.set_observed(false);
                    wait_for_mode(&drain, DrainMode::Shared);
                    total += start.elapsed();
                    controller.set_observed(true);
                    wait_for_mode(&drain, DrainMode::Dedicated);
                }
                total
            });
            drop(_writer);
            let _ = drain.finish();
        });
        group.finish();
    }

    #[cfg(target_os = "macos")]
    criterion_group!(
        benches,
        drain_throughput,
        concurrent_drains,
        finish_latency,
        set_observed_toggle
    );
    #[cfg(not(target_os = "macos"))]
    criterion_group!(benches, drain_throughput, concurrent_drains, finish_latency);
    criterion_main!(benches);
}

#[cfg(unix)]
fn main() {
    unix_benches::benches();
}
