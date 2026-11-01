# UI/UX Improvements & Frontend Product Specification — DockSure

**Project:** DockSure 🚲  
**Purpose:** Comprehensive UX audit, inconsistency resolutions, and frontend roadmap for a production-ready bike-share experience.

---

## 1. Executive Summary & Product Vision

The original prototype (v1.0) was conceived as a proof-of-concept centered around a machine learning constraint: predicting dock availability at a **static, fixed 20-minute interval**.

While technically interesting, this creates several logical and ergonomic contradictions for a real-world cyclist. The goal of this specification is to transform DockSure from a raw ML demo into an intuitive, real-time cycling assistant built around the user's actual journey:
1. **Finding a bike to depart** (Departure Station).
2. **Pedaling along an optimized bike route** (Estimated Travel Time / ETA).
3. **Guaranteeing a free dock upon arrival** (Arrival Station Forecast).

---

## 2. Audit of Existing Inconsistencies (v1.0)

| Identified Flaw | Current Behavior (v1.0) | Why It Is Problematic | Target Resolution (v2.0) |
|---|---|---|---|
| **1. Departure vs Arrival Logic** | Map colors all stations according to dock saturation risk. | Cyclists at their departure point need **bikes**, not empty docks! A full station (red) is ideal at departure but shown as a hazard. | **Two-phase dynamic coloring:** Default view shows bike availability; once departure is set, destination view shows dock availability. |
| **2. The Fixed 20-Minute Blind Spot** | Prediction horizon is hardcoded at $t + 20\text{ min}$. | If the cyclist's trip takes 6 minutes or 45 minutes, a 20-minute forecast does not match their real time of arrival (ETA). | **Dynamic ETA-based Horizon:** Forecast horizon adapts dynamically to the actual OSRM ride duration. |
| **3. Color Semantics Inversion** | Red = Full of bikes / No free docks. | In 95% of transit apps, Red = Empty / No bikes available. Users misinterpret red stations as empty. | Clear legend & inverted colors depending on phase (Green = Plenty of bikes at departure; Green = Plenty of docks at arrival). |
| **4. Intrusive Map Click** | Clicking the map silently overwrites input fields with raw GPS coordinates (`45.76, 4.82`). | Exploring the map or zooming accidentally wipes out user-entered street addresses. | Clicking a station opens an interactive popup with explicit action buttons: `[ 🚩 Start Here ]` and `[ 🏁 End Here ]`. |
| **5. Cluttered Map Tiles (POIs)** | Background map displays third-party POIs (Post offices, hospitals, businesses). | Visual noise makes it hard to distinguish bike stations from map labels. | Switch to clean, minimalist vector tiles (CartoDB Positron / Stadia) with high-contrast station markers. |
| **6. Missing Native Geolocation** | User must manually type an address or pan across the city. | High friction on mobile devices. | Add a clean "Locate Me" button using standard HTML5 Geolocation API. |

---

## 3. The 2-Phase Cyclist Workflow

```mermaid
flowchart TD
    subgraph Phase1 ["Phase 1: Finding a Bike (Departure)"]
        OpenApp["User Opens DockSure"] --> ViewBikes["Map displays BIKE AVAILABILITY"]
        ViewBikes --> ColorBikes["🟢 > 5 Bikes | 🟠 1–4 Bikes | 🔴 0 Bikes (Empty)"]
        ColorBikes --> SelectDep["Select Departure (Autocomplete / GPS / Click)"]
    end

    subgraph Phase2 ["Phase 2: Securing a Dock (Arrival)"]
        SelectDep --> EnterDest["Enter Destination Address / Station"]
        EnterDest --> RouteCalc["OSRM calculates bike route & ETA (e.g. 12 min)"]
        RouteCalc --> DynForecast["Model calculates dock saturation at t + ETA"]
        DynForecast --> ColorDocks["Map switches to DOCK SATURATION RISK at t + ETA"]
        ColorDocks --> Recommend["Suggest 3 best nearby docks (Lowest Risk + Closest)"]
    end

    subgraph Phase3 ["Phase 3: Ride & Third-Party Export"]
        Recommend --> Export["Export Route to Geovelo / Google Maps"]
    end
```

### 3.1. Phase 1: Departure Mode (Bike Sourcing)
* **Default Map State:** Stations are rendered based on **Available Bikes** (`num_vehicles_available`):
  * 🟢 **High Availability (Green):** $\ge 5$ bikes ready to ride.
  * 🟠 **Low Availability (Orange):** $1$ to $4$ bikes (hurry up).
  * 🔴 **Empty (Red):** $0$ bikes (cannot start here).
  * ⚪ **Out of Service (Grey):** Station closed or maintenance.
* **Unified Search Bar:** Autocomplete supporting:
  * Station names (e.g. "1024 - Rouville", "Bellecour").
  * French street addresses via `api-adresse.data.gouv.fr`.
  * Prominent landmarks (e.g. "Gare Part-Dieu", "Parc de la Tête d'Or").

### 3.2. Phase 2: Arrival Mode (Dynamic ETA Dock Forecasting)
* Once the departure point is established, the user selects their destination.
* **Bike Route Computation:** The Open Source Routing Machine (OSRM) calculates the realistic cycling trajectory and exact travel time:
  $$\text{ETA} = \Delta t_{\text{ride}}$$
* **Dynamic Prediction Horizon:**
  Instead of evaluating an arbitrary 20-minute interval, the saturation forecast evaluates:
  $$\mathbb{P}(\text{Docks at } t + \text{ETA} = 0)$$
* **Color Transition:** Destination stations switch to **Dock Risk Coloring**:
  * 🟢 **Low Risk:** High probability of empty parking docks upon arrival.
  * 🟠 **Medium Risk:** Moderate risk of filling up during the ride.
  * 🔴 **High Risk:** High probability of 0 free docks when arriving.
* **Smart Cards:** Top 3 stations near destination ranked by:
  1. *Walk distance remaining to final destination* (m).
  2. *Saturation probability at arrival time*.
  3. Badge tags: `RECOMMENDED`, `CLOSEST`, `LEAST FULL`.

---

## 4. Third-Party Navigation Handoff (The Anti-Meta-App Strategy)

> [!TIP]
> **Product Principle:** Do NOT build an in-app turn-by-turn voice GPS.  
> Building turn-by-turn mobile navigation inside a web browser is fragile (background screen sleep, battery drain, GPS drift). Instead, delegate the active navigation to specialized native apps via standard Universal Links.

Once the cyclist confirms their chosen departure and arrival stations, DockSure generates direct deep-links:

```text
┌────────────────────────────────────────────────────────┐
│  Bike route to 1024 - ROUVILLE ≈ 12 min (2.4 km)      │
│  Arrival Forecast: 94% chance of free dock (Low Risk)  │
├────────────────────────────────────────────────────────┤
│  [ 🚲 Open in Geovelo ]       [ 🗺️ Open in Google Maps ]│
└────────────────────────────────────────────────────────┘
```

### URL Schemas:
* **Google Maps (Bike Mode):**
  `https://www.google.com/maps/dir/?api=1&origin={lat},{lon}&destination={dest_lat},{dest_lon}&travelmode=bicycling`
* **Geovelo (France #1 Cycling App):**
  `https://www.geovelo.fr/lyon/route?from={lat},{lon}&to={dest_lat},{dest_lon}`
* **Apple Maps:**
  `http://maps.apple.com/?saddr={lat},{lon}&daddr={dest_lat},{dest_lon}&dirflg=b`

---

## 5. Technical Implementation Steps

1. **Map Tiles:** Replace raster OSM France tiles with CartoDB Positron:
   `https://{s}.basemaps.cartocdn.com/light_all/{z}/{x}/{y}{r}.png`
2. **Marker Popup Template:**
   ```html
   <div class="station-popup">
     <h4>1024 - ROUVILLE</h4>
     <p>🚲 Bikes: <b>12</b> | 🅿️ Free docks: <b>4 / 16</b></p>
     <div class="popup-actions">
       <button onclick="setDeparture('1024')">🚩 Start Here</button>
       <button onclick="setArrival('1024')">🏁 End Here</button>
     </div>
   </div>
   ```
3. **Dynamic Horizon Calculation:**
   Pass the calculated OSRM duration (in minutes) to the prediction endpoint:
   `GET /stations?eta={ride_minutes}`
