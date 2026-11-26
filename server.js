const express = require("express");
const app = express();
const JobQueue  = require("./job_queue.js");
const queue = new JobQueue();
app.use(express.json());

function completeAJob() {
    return new Promise((resolve) => {
        let success = null;
        queue.on("completed", (options) => { success = `Job with id ${options.jobId} has completed as ${options.result}`; }); 
        const handler = () => {
            return Promise.resolve(`the transaction is successful`)
        } 
        queue.add({ handler: handler });
        setTimeout(() => {
            resolve({ success });
        }, 500)
    })
}

function letAJobFail() {
    return new Promise((resolve) => {
        let result = null;
        queue.on("deadletter", (options) => { result = `Job with id ${options.jobId}, dead at ${options.deadAt} is in the deadletter queue.`; });
        const handler = () => {
            throw new Error("Severely broken job"); // instantly pushes job to deadletter map.
        }
        queue.add({handler: handler});
        setTimeout(() => {
            resolve({ result });
        }, 500)
    })
}

function requeueAJob(jobId) {
    return new Promise((resolve) => {
        let result = null;
        queue.on("completed", (options) => { result = `Job with id ${options.jobId} has completed as ${options.result}`; }); 
        const job = queue.deadLetters.get(jobId);
        const handler = () => {
            return Promise.resolve(`Now it is successful`)
        }
        queue.requeueDeadletter({job: job, handler: handler});
        setTimeout(() => {
            resolve({ result, job })
        }, 500)
    })
}

app.post("/jobs", async (req, res) => {
    const verified = await completeAJob();
    if (verified.success) {
         return res.status(201).json({
            "message": `${verified.success}`
        })
    } else {
        return res.status(500).json({
            "error": `Internal server malady`,
        })
    }
})

app.get("/jobs/stats", (req, res) => {
    return res.status(200).json({
         "message": `${queue.stats()}`,
    })
})

app.get("/jobs/deadletter", (req, res) => {
    for (const key of queue.deadLetters.keys()) {
        return res.status(200).json({
            "message": `a deadletter job with id ${key}`
        })
    }
})

app.post("/jobs/deadletter", async (req, res) => {
    const getFailedJob = await letAJobFail();
    if (getFailedJob.result) {
        return res.status(200).json({
            "message": `${getFailedJob.result}`,
        })
    } else {
        return res.status(500).json({
            "error": "One kain server malady",
        })
    }
})

app.post("/jobs/:id/requeue", async (req, res) => {
    const requeue = await requeueAJob(req.params.id);
    if (requeue.result) {
        res.status(200).json({
            "message": `Job successfully requeued, status now ${requeue.job.status}`
        })
    } else {
        res.status(500).json({
            "error": `Internal server malady, result is ${requeue.result}`,
        })
    }
})

app.listen(3000, () => console.log(`node is listening for connections at port 3000`));