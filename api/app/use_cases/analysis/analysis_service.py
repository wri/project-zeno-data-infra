import logging
import traceback
import uuid

import newrelic.agent as nr_agent

from app.analysis.common.analysis import FeatureTooSmallError
from app.domain.analyzers.analyzer import Analyzer
from app.domain.models.analysis import Analysis
from app.domain.repositories.analysis_repository import AnalysisRepository
from app.models.common.analysis import (
    AnalysisErrorCode,
    AnalysisStatus,
    AnalyticsIn,
    AnalyticsOut,
)


def resource_thumbprint(analytics_in: AnalyticsIn, analyzer: Analyzer) -> uuid.UUID:
    return uuid.uuid5(
        uuid.NAMESPACE_DNS,
        f"{analytics_in.thumbprint()}{analyzer.thumbprint()}",
    )


class AnalysisService:
    def __init__(
        self, analysis_repository: AnalysisRepository, analyzer: Analyzer, event: str
    ):
        self.analysis_repository = analysis_repository
        self.analyzer = analyzer
        self.event = event
        self.analytics_resource: AnalyticsOut = AnalyticsOut()  # Dummy
        self.analytics_resource_id: uuid.UUID | None = None  # Dummy

    def event_name(self) -> str:
        return self.event

    @nr_agent.background_task(name="AnalysisService.do", group="Task")
    async def do(self) -> None:
        if self.analytics_resource_id is None:
            raise Exception("Set analytics_resource before calling this method")
        try:
            if self.analytics_resource.metadata is None:
                raise Exception("Set analytics_resource before calling this method")

            if self.analytics_resource.status is not None:
                return  # analysis is in progress, complete, or failed

            metadata = self.analytics_resource.metadata.copy()
            aoi = metadata.pop("aoi")

            nr_agent.add_custom_attributes(
                {
                    "args.metadata": {
                        **metadata,
                        "aoi_type": aoi.get("type"),
                        **(
                            {
                                "aoi_count": len(
                                    aoi.get("feature_collection", {}).get(
                                        "features", []
                                    )
                                )
                            }
                            if aoi.get("type") == "feature_collection"
                            else {
                                "aoi_ids_sample": aoi.get("ids", [])[:10],
                                "aoi_count": len(aoi.get("ids", [])),
                            }
                        ),
                    }
                }.items()
            )
            self.analytics_resource.status = AnalysisStatus.pending
            analysis = Analysis(
                metadata=self.analytics_resource.metadata,
                result=self.analytics_resource.result,
                status=self.analytics_resource.status,
            )
            await self.analysis_repository.store_analysis(
                self.analytics_resource_id, analysis
            )

            await self.analyzer.analyze(analysis)

            # Analyzers may add to the metadata, e.g. the data window they served.
            self.analytics_resource.metadata = analysis.metadata
            self.analytics_resource.status = AnalysisStatus.saved
            self.analytics_resource.result = analysis.result
            await self.analysis_repository.store_analysis(
                self.analytics_resource_id,
                Analysis(
                    metadata=self.analytics_resource.metadata,
                    result=self.analytics_resource.result,
                    status=self.analytics_resource.status,
                ),
            )
        except FeatureTooSmallError as e:
            logging.warning(
                {
                    "event": f"{self.event}_analytics_feature_too_small",
                    "severity": "medium",
                    "metadata": self.analytics_resource.metadata,
                    "error_details": str(e),
                }
            )
            await self._store_failure(
                error_code=AnalysisErrorCode.area_too_small, error_message=str(e)
            )
        except TimeoutError as e:
            logging.warning(
                {
                    "event": f"{self.event}_analytics_timeout",
                    "severity": "medium",
                    "metadata": self.analytics_resource.metadata,
                    "error_details": str(e),
                }
            )
            await self._store_failure(
                error_code=AnalysisErrorCode.timed_out,
                error_message="Analysis timed out. Try a smaller AOI or a shorter "
                "date range.",
            )
        except Exception as e:
            logging.error(
                {
                    "event": f"{self.event}_analytics_processing_failure",
                    "severity": "high",
                    "metadata": self.analytics_resource.metadata,
                    "resource_id": self.analytics_resource_id,
                    "analysis_repository": self.analysis_repository,
                    "analyzer": self.analyzer,
                    "error_type": e.__class__.__name__,
                    "error_details": str(e),
                    "stack_trace": traceback.format_exc(),
                }
            )
            # The reason is internal, so it stays in the log.
            await self._store_failure()

    async def _store_failure(
        self,
        error_code: AnalysisErrorCode | None = None,
        error_message: str | None = None,
    ) -> None:
        self.analytics_resource.status = AnalysisStatus.failed
        self.analytics_resource.result = None
        self.analytics_resource.error_code = error_code
        self.analytics_resource.message = error_message
        await self.analysis_repository.store_analysis(
            self.resource_thumbprint(),
            Analysis(
                metadata=self.analytics_resource.metadata,
                result=None,
                status=AnalysisStatus.failed,
                error_code=error_code,
                error_message=error_message,
            ),
        )

    def get_status(self) -> AnalysisStatus:
        return self.analytics_resource.status or AnalysisStatus.pending

    async def set_resource_from(self, data: AnalyticsIn):
        self.analytics_resource_id = resource_thumbprint(data, self.analyzer)

        analysis: Analysis = await self.analysis_repository.load_analysis(
            self.analytics_resource_id
        )
        if analysis.status == AnalysisStatus.failed and analysis.error_code is None:
            # A failure with a code is kept: an area stays too small, and a request
            # that timed out would likely use as much compute to time out again.
            # Any other, such as a crash or a failure stored before there were
            # codes, is run again.
            analysis = Analysis(metadata=None, result=None, status=None)

        self.analytics_resource = AnalyticsOut(
            metadata=analysis.metadata or data.model_dump(),
            result=analysis.result,
            status=analysis.status,
            error_code=analysis.error_code,
            message=analysis.error_message,
        )

        if self.analytics_resource.status is None:  # store placeholder immediately
            await self.analysis_repository.store_analysis(
                self.analytics_resource_id,
                Analysis(
                    metadata=self.analytics_resource.metadata, result=None, status=None
                ),
            )

    def resource_thumbprint(self) -> uuid.UUID:
        if self.analytics_resource_id is None:
            raise Exception("Set analytics_resource before calling this method")
        return self.analytics_resource_id
