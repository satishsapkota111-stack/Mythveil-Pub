import unittest

from production_modes import AN, CF, AG
from pipeline.workflow_routing import (
    STICKMEN_RENDERER, CF_RENDERER, AGNES_RENDERER,
    renderer_for_workflow, video_provider_label,
)
from pipeline.special_renderer_registry import (
    ensure_special_renderer_available, special_video_provider_snapshot,
)


class StickmenRoutingTests(unittest.TestCase):
    def test_an_routes_to_stickmen(self):
        self.assertEqual(renderer_for_workflow("creator", AN), STICKMEN_RENDERER)
        self.assertEqual(STICKMEN_RENDERER, "stickmen")

    def test_cf_and_agnes_remain_separate(self):
        self.assertEqual(renderer_for_workflow("creator", CF), CF_RENDERER)
        self.assertEqual(renderer_for_workflow("creator", AG), AGNES_RENDERER)

    def test_all_special_workflows_use_stickmen(self):
        for workflow in ("how", "whatif", "why"):
            self.assertEqual(renderer_for_workflow(workflow), STICKMEN_RENDERER)
            self.assertEqual(ensure_special_renderer_available(workflow, AN), STICKMEN_RENDERER)

    def test_special_provider_snapshot_is_native(self):
        self.assertEqual(special_video_provider_snapshot(AN), "native")

    def test_user_facing_label_no_longer_names_osatura(self):
        label = video_provider_label("creator", AN)
        self.assertIn("Stickmen", label)
        self.assertNotIn("OSATURA", label)


if __name__ == "__main__":
    unittest.main()
