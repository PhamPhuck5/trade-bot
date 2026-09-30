"""Authenticated REST routes for durable training exports."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Response, status
from fastapi.responses import FileResponse

from historian.api.router import get_export_service
from historian.api.schemas.exports import (
    PublicExportStatus,
    PublicTrainingExportRequest,
    PublicTrainingProfileExportRequest,
    serialize_export_status,
)
from historian.exports.manifest import encode_manifest
from historian.services.exports import TrainingExportService

router = APIRouter(prefix="/datasets/exports")


@router.post("", response_model=PublicExportStatus, status_code=status.HTTP_202_ACCEPTED)
async def request_training_export(
    request: PublicTrainingExportRequest,
    service: Annotated[TrainingExportService, Depends(get_export_service)],
) -> PublicExportStatus:
    return serialize_export_status(await service.request_export(request.to_domain()))


@router.post(
    "/profiles/training-full-v1",
    response_model=PublicExportStatus,
    status_code=status.HTTP_202_ACCEPTED,
)
async def request_training_export_profile(
    request: PublicTrainingProfileExportRequest,
    service: Annotated[TrainingExportService, Depends(get_export_service)],
) -> PublicExportStatus:
    return serialize_export_status(await service.request_profile_export(request.to_domain()))


@router.get("/{export_id}", response_model=PublicExportStatus)
async def get_training_export(
    export_id: UUID,
    service: Annotated[TrainingExportService, Depends(get_export_service)],
) -> PublicExportStatus:
    return serialize_export_status(await service.get_export(export_id))


@router.get("/{export_id}/manifest")
async def get_training_export_manifest(
    export_id: UUID,
    service: Annotated[TrainingExportService, Depends(get_export_service)],
) -> Response:
    manifest = await service.get_manifest(export_id)
    return Response(encode_manifest(manifest), media_type="application/json")


@router.get("/{export_id}/artifacts/{artifact_id}", response_class=FileResponse)
async def download_training_export_artifact(
    export_id: UUID,
    artifact_id: UUID,
    service: Annotated[TrainingExportService, Depends(get_export_service)],
) -> FileResponse:
    download = await service.get_artifact(export_id, artifact_id)
    return FileResponse(
        download.path,
        media_type="application/vnd.apache.parquet",
        filename=download.filename,
        headers={
            "Content-Length": str(download.byte_size),
            "ETag": f'"sha256:{download.sha256}"',
            "X-Checksum-SHA256": download.sha256,
        },
    )
