"""Landing in-place enrichment pipeline."""

from ..models import PipelineMode
from ..pipeline import PipelineDefinition
from ..stages import CheckTrajectoryStage, FreeCotStage, UpdateIsTrainableStage


def build_pipeline() -> PipelineDefinition:
    """Build the extensible landing in-place enrichment pipeline."""

    return PipelineDefinition(
        name="landing_enrichment_pipeline",
        # The warning-only check preserves v8 plan compatibility: completed
        # chunks stay valid, while remaining chunks begin running the check.
        version="8",
        mode=PipelineMode.LANDING,
        stages=(CheckTrajectoryStage(), UpdateIsTrainableStage(), FreeCotStage()),
    )


__all__ = ["build_pipeline"]
