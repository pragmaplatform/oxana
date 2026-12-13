use crate::semaphores_map::QueuePermit;

#[derive(Debug)]
pub struct WorkerJob {
    pub job_id: String,
    pub envelope: Option<crate::JobEnvelope>,
    pub permit: QueuePermit,
}
