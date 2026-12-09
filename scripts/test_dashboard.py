"""Exercise the dashboard with actual exported sample results."""
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
from streamlit.testing.v1 import AppTest
from data import read_exports, filter_dataset

app_path = Path("dashboard/app.py").resolve()
app = AppTest.from_file(str(app_path)).run(timeout=30)
assert not app.exception, app.exception
assert [metric.value for metric in app.metric][:3] == ["10,000", "3,615", "517"]
app.multiselect[0].select("30801593").run(timeout=30)
assert not app.exception
assert app.metric[0].value == "261"
next(w for w in app.radio if w.label == "Window source").set_value("Streaming").run(timeout=30)
assert not app.exception and any("No streaming" in item.value for item in app.info)
next(w for w in app.selectbox if w.label == "Rank campaigns by").set_value("ctr").run(timeout=30)
assert not app.exception
app.checkbox[0].uncheck().run(timeout=30)
assert not app.exception
frames = read_exports("analytics-output")
dataset = frames["historical_metrics"].dataset_id.iloc[0]
assert len(filter_dataset(frames, dataset)["historical_metrics"]) == 637
assert filter_dataset(frames, "absent")["historical_metrics"].empty
with TemporaryDirectory() as empty:
    os.environ["ANALYTICS_OUTPUT"] = empty
    no_data = AppTest.from_file(str(app_path)).run(timeout=30)
    assert not no_data.exception and any("No historical" in item.value for item in no_data.info)
os.environ.pop("ANALYTICS_OUTPUT", None)
print("PASS: real metrics, campaign filter, ranking selection, streaming empty state, alerts toggle, dataset isolation and missing-data state")
