import logging
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException, Response, status
from sqlalchemy.orm import Session

from taskflow.db import get_session
from taskflow.models import Job, OutboxEvent
from taskflow.schemas import JobAccepted, JobDetails, JobSubmission

router = APIRouter(prefix="/jobs", tags=["jobs"])
logger = logging.getLogger(__name__)
DatabaseSession = Annotated[Session, Depends(get_session)]


@router.post("", status_code=status.HTTP_202_ACCEPTED)
def submit_job(
    submission: JobSubmission, response: Response, session: DatabaseSession
) -> JobAccepted:
    job_id = uuid4()
    with session.begin():
        session.add(
            Job(id=job_id, type=submission.type, payload=submission.payload.model_dump())
        )
        session.flush()
        session.add(
            OutboxEvent(id=uuid4(), job_id=job_id, event_type="job.queued")
        )

    response.headers["Location"] = f"/jobs/{job_id}"
    logger.info("Job queued", extra={"job_id": str(job_id)})
    return JobAccepted(id=job_id)


@router.get("/{job_id}")
def get_job(job_id: UUID, session: DatabaseSession) -> JobDetails:
    job = session.get(Job, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return JobDetails.model_validate(job)
