import Foundation

/// What a streamed request does with its body. A body that is streamed is
/// handed on in the pieces the network delivers, and never kept whole.
struct RESTStreamingBody: Sendable {
    /// A request that stays open (a followed log) gets a session of its
    /// own, as a watch does, so resetting the shared connections ends it.
    /// A pause longer than its timeout ends it as the server closing it
    /// would, not as a failure.
    let staysOpen: Bool
    /// The server answered with success; the body follows.
    let onOpen: @Sendable () async -> Void
    let onChunk: @Sendable (Data) async throws -> Void
}

/// One request's response and then its body as it arrives. The task's own
/// delegate sees only the response and the data; TLS and authentication
/// challenges still go to the session's delegate.
final class RESTResponseByteStream: NSObject, URLSessionDataDelegate, @unchecked Sendable {
    let chunks: AsyncThrowingStream<Data, Error>

    private let chunkContinuation: AsyncThrowingStream<Data, Error>.Continuation
    private let lock = NSLock()
    private var responseWaiter: CheckedContinuation<URLResponse, Error>?
    private var task: URLSessionDataTask?
    private var isCancelled = false

    override init() {
        (chunks, chunkContinuation) = AsyncThrowingStream.makeStream(of: Data.self, throwing: Error.self)
        super.init()
        chunkContinuation.onTermination = { [weak self] _ in
            self?.cancel()
        }
    }

    /// Sends the request and waits for the response's status and headers.
    func open(_ request: URLRequest, in session: URLSession) async throws -> URLResponse {
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<URLResponse, Error>) in
                let task = session.dataTask(with: request)
                task.delegate = self
                lock.lock()
                guard !isCancelled else {
                    lock.unlock()
                    // Never started; cancelled so the session lets go of it.
                    task.cancel()
                    continuation.resume(throwing: CancellationError())
                    return
                }
                responseWaiter = continuation
                self.task = task
                lock.unlock()
                task.resume()
            }
        } onCancel: {
            cancel()
        }
    }

    /// The rest of a body that is read whole, such as an error's: at most
    /// `limit` bytes of it, and no waiting for more than that.
    func remainingData(limit: Int = 4 * 1024 * 1024) async throws -> Data {
        var data = Data()
        for try await chunk in chunks {
            data.append(chunk.prefix(limit - data.count))
            if data.count >= limit {
                cancel()
                break
            }
        }
        return data
    }

    func cancel() {
        lock.lock()
        isCancelled = true
        let task = self.task
        lock.unlock()
        task?.cancel()
    }

    func urlSession(
        _ session: URLSession,
        dataTask: URLSessionDataTask,
        didReceive response: URLResponse,
        completionHandler: @escaping (URLSession.ResponseDisposition) -> Void
    ) {
        lock.lock()
        let waiter = responseWaiter
        responseWaiter = nil
        lock.unlock()
        waiter?.resume(returning: response)
        completionHandler(.allow)
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
        chunkContinuation.yield(data)
    }

    func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        lock.lock()
        let waiter = responseWaiter
        responseWaiter = nil
        self.task = nil
        lock.unlock()
        waiter?.resume(throwing: error ?? URLError(.badServerResponse))
        if let error {
            chunkContinuation.finish(throwing: error)
        } else {
            chunkContinuation.finish()
        }
    }
}
