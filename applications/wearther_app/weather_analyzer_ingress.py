from collections import deque
from typing import Optional
from fastapi import FastAPI
from pydantic import BaseModel
import uvicorn

app = FastAPI(title="weather-analyzer")

# Keep track of the last 180 readings for trend analysis
HISTORY_WINDOW_SIZE = 180
pressure_history = deque(maxlen=HISTORY_WINDOW_SIZE)
temperature_history = deque(maxlen=HISTORY_WINDOW_SIZE)


class WeatherReading(BaseModel):
    pressure: Optional[float] = None
    temperature: Optional[float] = None


def evaluate_alerts(temperature, pressure_diff, temp_diff):
    """Generates user-friendly alerts based on thresholds and trends."""
    alerts = {
        "alert_level": "NORMAL",
        "alert_message": "All environmental readings are normal.",
    }

    # Check for rapid barometric drops/rises
    if pressure_diff < -1.5:
        alerts["alert_level"] = "WARNING"
        alerts["alert_message"] = (
            "Severe pressure drop detected! Expect heavy rain, storms, or a sharp weather change."
        )
    elif pressure_diff > 1.5:
        alerts["alert_level"] = "INFO"
        alerts["alert_message"] = (
            "Barometric pressure rising rapidly. Weather is clearing up."
        )

    # Check rapid temperature swings
    if temp_diff <= -4.0:
        alerts["alert_level"] = "WARNING"
        alerts["alert_message"] = (
            f"Rapid temperature drop ({temp_diff:+.1f}°C across window) detected!"
        )
    elif temp_diff >= 4.0:
        alerts["alert_level"] = "INFO"
        alerts["alert_message"] = (
            f"Rapid temperature rise ({temp_diff:+.1f}°C across window) detected!"
        )

    # Check absolute temperature thresholds (highest priority if breached)
    if temperature is not None:
        if temperature > 35.0:
            alerts["alert_level"] = "CRITICAL"
            alerts["alert_message"] = (
                "HIGH TEMPERATURE ALERT! Indoor environment is dangerously hot."
            )
        elif temperature < 10.0:
            alerts["alert_level"] = "WARNING"
            alerts["alert_message"] = (
                "Low temperature alert! Risk of cold drafts or freezing."
            )

    return alerts


def analyze_pressure_trend(history):
    if len(history) < 5:
        return "Collecting data...", 0.0

    diff = history[-1] - history[0]

    if diff > 1.5:
        forecast = "Improving rapidly / Clearing skies"
    elif diff < -1.5:
        forecast = "Storm or heavy precipitation approaching rapidly!"
    elif diff > 0.5:
        forecast = "Pressure rising, weather improving"
    elif diff < -0.5:
        forecast = "Pressure dropping, weather worsening"
    else:
        forecast = "Stable conditions"

    return forecast, diff


def analyze_temperature_trend(history):
    if not history:
        return {
            "temp_trend": "No temperature data",
            "temp_diff_c": 0.0,
            "temp_min_c": None,
            "temp_max_c": None,
            "temp_avg_c": None,
        }

    temp_min = round(min(history), 2)
    temp_max = round(max(history), 2)
    temp_avg = round(sum(history) / len(history), 2)

    if len(history) < 5:
        trend = "Collecting data..."
        diff = 0.0
    else:
        diff = round(history[-1] - history[0], 2)
        if diff >= 4.0:
            trend = "Warming rapidly"
        elif diff <= -4.0:
            trend = "Cooling rapidly"
        elif diff >= 1.0:
            trend = "Warming gradually"
        elif diff <= -1.0:
            trend = "Cooling gradually"
        else:
            trend = "Temperature steady"

    return {
        "temp_trend": trend,
        "temp_diff_c": diff,
        "temp_min_c": temp_min,
        "temp_max_c": temp_max,
        "temp_avg_c": temp_avg,
    }


@app.get("/health", status_code=200)
def health():
    return {
        "status": "ok",
        "service": "weather-analyzer",
        "pressure_samples_count": len(pressure_history),
        "temperature_samples_count": len(temperature_history),
    }


@app.post("/weather", status_code=200)
def analyze_weather(data: WeatherReading):
    if data.pressure is not None:
        pressure_history.append(float(data.pressure))
    if data.temperature is not None:
        temperature_history.append(float(data.temperature))

    forecast, pressure_diff = analyze_pressure_trend(pressure_history)
    temp_stats = analyze_temperature_trend(temperature_history)
    alert_data = evaluate_alerts(
        data.temperature, pressure_diff, temp_stats["temp_diff_c"]
    )

    response_payload = {
        "status": "success",
        "temperature_c": data.temperature,
        "pressure_hpa": data.pressure,
        "weather_forecast": forecast,
        "temp_trend": temp_stats["temp_trend"],
        "temp_diff_c": temp_stats["temp_diff_c"],
        "temp_min_c": temp_stats["temp_min_c"],
        "temp_max_c": temp_stats["temp_max_c"],
        "temp_avg_c": temp_stats["temp_avg_c"],
        "alert_level": alert_data["alert_level"],
        "alert_message": alert_data["alert_message"],
        "pressure_samples_count": len(pressure_history),
        "temperature_samples_count": len(temperature_history),
    }

    print(response_payload)
    return response_payload


@app.post("/reset", status_code=200)
def reset_history():
    pressure_history.clear()
    temperature_history.clear()
    response_payload = {
        "status": "success",
        "message": "Pressure and temperature history cleared",
        "pressure_samples_count": len(pressure_history),
        "temperature_samples_count": len(temperature_history),
    }
    print(response_payload)
    return response_payload


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
