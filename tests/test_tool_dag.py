import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from tool_dag import (  # noqa: E402
    DAGError,
    Node,
    NodeResult,
    Tool,
    ToolDAG,
    build_demo_dag,
)


class TestTopological(unittest.TestCase):
    def test_layers_order(self):
        dag = ToolDAG()
        dag.register_tool(Tool("noop", lambda p: None))
        dag.add_node(Node("a", "noop"))
        dag.add_node(Node("b", "noop", depends=["a"]))
        dag.add_node(Node("c", "noop", depends=["b"]))
        self.assertEqual(dag.topological_layers(), [["a"], ["b"], ["c"]])

    def test_parallel_same_layer(self):
        dag = ToolDAG()
        dag.register_tool(Tool("noop", lambda p: None))
        for n in ("a", "b", "c"):
            dag.add_node(Node(n, "noop"))
        self.assertEqual(dag.topological_layers(), [["a", "b", "c"]])

    def test_cycle_detected(self):
        dag = ToolDAG()
        dag.register_tool(Tool("noop", lambda p: None))
        dag.add_node(Node("a", "noop", depends=["b"]))
        dag.add_node(Node("b", "noop", depends=["a"]))
        with self.assertRaises(DAGError):
            dag.topological_layers()

    def test_missing_dep(self):
        dag = ToolDAG()
        dag.register_tool(Tool("noop", lambda p: None))
        dag.add_node(Node("a", "noop", depends=["ghost"]))
        with self.assertRaises(DAGError):
            dag.validate()

    def test_unknown_tool(self):
        dag = ToolDAG()
        dag.add_node(Node("a", "ghost"))
        with self.assertRaises(DAGError):
            dag.validate()


class TestResolveParams(unittest.TestCase):
    def test_placeholder(self):
        node = Node("a", "t", {"x": "${up}", "n": 2})
        params = ToolDAG.resolve_params(node, {"up": "VALUE"})
        self.assertEqual(params["x"], "VALUE")
        self.assertEqual(params["n"], 2)

    def test_nested(self):
        node = Node("a", "t", {"x": {"y": ["${up}"]}})
        params = ToolDAG.resolve_params(node, {"up": "Z"})
        self.assertEqual(params["x"]["y"][0], "Z")


class TestExecute(unittest.TestCase):
    def test_demo_runs_all_ok(self):
        dag = build_demo_dag()
        results = dag.run()
        self.assertEqual(len(results), 4)
        self.assertTrue(all(r.ok for r in results.values()))

    def test_outputs_dependency_injection(self):
        dag = build_demo_dag()
        dag.run()
        self.assertIn("资料", str(dag.results["n_sum"].output))
        self.assertIn("报告", str(dag.results["n_render"].output))

    def test_retry_succeeds(self):
        dag = ToolDAG()
        state = {"count": 0}

        def flaky(p):
            state["count"] += 1
            if state["count"] < 3:
                raise RuntimeError("boom")
            return "done"

        dag.register_tool(Tool("flaky", flaky))
        dag.add_node(Node("n", "flaky", retry=3))
        res = dag.run()["n"]
        self.assertTrue(res.ok)
        self.assertEqual(res.attempts, 3)

    def test_stop_on_failure(self):
        dag = ToolDAG()
        dag.register_tool(Tool("bad", lambda p: 1 / 0))
        dag.register_tool(Tool("good", lambda p: "ok"))
        dag.add_node(Node("a", "bad"))
        dag.add_node(Node("b", "good", depends=["a"]))
        results = dag.run(stop_on_failure=True)
        self.assertFalse(results["a"].ok)
        self.assertNotIn("b", results)

    def test_summary(self):
        dag = build_demo_dag()
        dag.run()
        s = dag.summary()
        self.assertEqual(s["succeeded"], 4)
        self.assertEqual(s["failed"], 0)

    def test_json(self):
        dag = build_demo_dag()
        dag.run()
        self.assertIn("events", dag.to_json())


if __name__ == "__main__":
    unittest.main()
