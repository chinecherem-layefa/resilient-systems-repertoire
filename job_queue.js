const { EventEmitter } = require('events'); // grab node.js events module. Destructuring EventsEmmitter object gives us access to its methods that we are going to be using.
const crypto = require('crypto'); // grab node.js' cryptographic module.

// A factory function, creates a new typical job object every time it is called
function createJob(payload, options = {}) {
    return {
        payload,
        id: crypto.randomUUID(),
        status: 'queued', // 'queued', 'processing', 'completed', 'failed', 'deadletter'.
        createdAt: Date.now(),
        attempts: 0,
        lastError: null,
        maxRetries: options.maxRetries ?? 3,
        nextRetryAt: null, 
    }
}

// queue.add() // this is the public API that handles the entry of a new job into a queue(durable buffer, needs instances too).
class JobQueue extends EventEmitter {
    constructor(options = {}) { // for setting up new Jobqueue classes.
        super(); // super helps in chaining EventsEmmitter's methods addresses to make them accessible to the new objects.
        this._now = options.now ?? Date.now;
        this.jobs = new Map(); // Registry for every active jobs.
        this.pending = []; 
        this.delayed = [];
        this.deadLetters = new Map(); // Registry for jobs that need external intervention.
        this.maxSize = options.maxSize ?? Infinity;
        this.retryTimes = [];
        this.isProcessing = false;
    }

    // Externally called methods.
    add({payload, options, handler}) {
        if (this.pending.length >= this.maxSize) {
            throw new Error(`Queue is full with ${this.pending.length} jobs, maximum size is ${this.maxSize}`);
        }
        const job = createJob(payload, options);
        this.jobs.set(job.id, job);
        this._enqueue(job, handler);
        return job;
    }

    process(handler) {
        try {
            if (this.isProcessing) {
                throw new Error("Hang on, a job is processing, remember we have only one worker for now.")
            }
            setImmediate(() => this._worker(handler));
        } catch(err) {
            console.log(err);
        }
    }

    _enqueue(job, handler) {
        // for the sole purpose of enqueueing jobs
        this.pending.push(job.id);
        job.status = 'queued'; // due to 'deadletter'd jobs returning back.
        this.emit('queued', {jobId: job.id});
        this.process(handler);
    }

    _getNext() { // getting next jobs, should let us know when queue is empty.
        if (this.pending.shift === undefined) {
            return null;
        } 
        return this.jobs.get(this.pending.shift());
    }

    async _worker(handler) { // function of this worker/consumer is to hand the job to the handler. Simple. Navigate that. 
        if (this.pending.length !== 0) {
            setImmediate(() => {
                this._processJob(this._getNext(), handler);
                setImmediate(() => this._worker(handler));
            })
        }
    }
    

    async _processJob(job, handler) {
        let timerId;
        this.isProcessing = true;
        const timeoutMs = 30_000;
        const timeoutPromise = new Promise((_, reject) => {
            timerId = setTimeout(() => reject(new Error(`Visibility timeout of ${timeoutMs} elasped`)), timeoutMs);
        })

        try {
            const result = await Promise.race([handler(job.payload), timeoutPromise]);
            clearTimeout(timerId);
            this.isProcessing = false;
            this._handleSuccess(job, result);
        } catch(err) {
            this._handleFailure(job, err);
            clearTimeout(timerId);
            this.isProcessing = false;
        }
    }

    _handleFailure(job, err) {
        job.attempts += 1;
        job.status = 'failed';
        job.lastError = err.message;
        this.emit('failed', {jobId: job.id});
        const neverRetry = (job.attempts > job.maxRetries) || (job.lastError === "Severely broken job");
        if (neverRetry) {
            this._sendToDLQ(job);
        } else {
            this._scheduleRetry(job);
        }
    }

    _handleSuccess(job, result) {
        job.status = 'completed';
        this.emit( "completed", {jobId: job.id, result: result});
    }

    _scheduleRetry(job) {
        const baseDelay = 1_000;
        const expBackoff = Math.pow(2, job.attempts) * 1000;
        const jitter = Math.random() * baseDelay;
        job.nextRetryAt = expBackoff + jitter;
        this.delayed.push(job);
        this.emit("requeued", {jobId: job.id});
        this._pushRetryJob();
    }

    _sendToDLQ(job) {
        job.status = "deadletter";
        this.deadLetters.set(job.id, {
            job: job,
            deadAt: new Date().toISOString(), // useful for tracking DLQ depth.
        })
        this.emit("deadletter", { jobId: job.id, deadAt: this.deadLetters.get(job.id).deadAt });
        const deleted = this.jobs.delete(job.id);
        console.log(deleted);
    }

    _pushRetryJob() {
        if (!intervalMs) { var intervalMs = 0; }
        return setInterval(() => {
            this.delayed.forEach(job => {
                if(!this.retryTimes.includes(job.nextRetryAt)) {
                    this.retryTimes.push(job.nextRetryAt);
                }
            })
            this.retryTimes = this.retryTimes.filter(time => {
                if (time <= intervalMs) {
                    return false;
                }
                this.delayed = this.delayed.filter(job => {
                    if (job.nextRetryAt >= time) {
                        this.pending.push(job.id);
                        return false;
                    }
                })
            })

            intervalMs = Math.min(...this.retryTimes);
        }, intervalMs);
    }

    // Logging and control
    stats() {
        return `pending jobs: ${this.pending.length}, Delayed jobs: ${this.delayed.length}, Jobs in DLQ: ${this.deadLetters.size}, Total jobs in durable buffer: ${this.jobs.size}`;
    }

    stop() {
        this.maxSize = this.pending.length;
        clearInterval(this._pushRetryJob);
    }

    requeueDeadletter({job, handler}) {
        this.deadLetters.delete(job.job.id);
        this.jobs.set(job.id, job);
        this._enqueue(job, handler);
    }
}

module.exports = JobQueue;

// // Testing suite
// function runTests() {
//     console.log("\u2726".repeat(12),"\u2606".repeat(10),"\u2605".repeat(12));
//     console.log("           Test Suite      ");
//     console.log("\u2726".repeat(12),"\u2606".repeat(10),"\u2605".repeat(12));

//     // Asserting and confirming
//     function assert(condition, message) {
//         if(condition) {
//             console.log(message);
//         } else {
//             console.error(`Error: ${message}`);
//         }
//     }

//     function wait({ms, jobType, job, arrayname}) {
//         setTimeout(() => {
//             assert(jobType.includes(job.id), `It was a massive success, ${arrayname} now contains ${jobType.pop()}`);
//         }, ms);
//     }

//     // Checking the happy path
//     {
//         const fakeTime = Date.now(); // returns milliseconds since Unix Epoch at the time of registering and stores the value as fakeTime
//         const queue = new JobQueue({ now: fakeTime });
//         const completedJobs = [];
//         queue.on("completed", (options) => { completedJobs.push(options.jobId); } );
//         const handler = function() {
//                 return Promise.resolve("Transaction is very successful");
//         }
//         const job = queue.add({handler: handler});
//         wait({ms: 500, jobType: completedJobs, job: job, arrayname: "completedJobs"}); // wait before asserting.
//     }

//     // Checking the retry path for a single failure;
//     // {
//     //     let shouldFail = true;
//     //     const handler = function() {
//     //         if (shouldFail) {
//     //             throw new Error('Transient failure');
//     //         } else {
//     //             console.log(`the handler ran the second time.`)
//     //             return Promise.resolve(`Now job is successful after a one time failure`);
//     //         }
//     //         shouldFail = false;
//     //     }
//     //     const queue = new Jobqueue();
//     //     const failed = [];
//     //     queue.on("requeued", (objoptions) => { console.log(`${objoptions.jobId} has been requeued`) })
//     //     queue.on("failed", (options) => failed.push(options.jobId));
//     //     const job = queue.add({handler: handler});
//     //     wait({ms: 1000, jobType: failed, job: job, arrayname: "failedJobs"});
//     //     queue.stats();
//     // }

// }

// runTests();