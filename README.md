# polySurveillor

A real-time WebSocket monitoring and visualization tool for Polymarket data streams.

## Features

- **Live Data Visualization**: Real-time charting using Highcharts Stock library
- **WebSocket Monitoring**: Captures and logs WebSocket traffic from Polymarket
- **Market Filtering**: Filter data by specific markets
- **Price Tracking**: Monitor best bid and best ask prices in real-time
- **Interactive Charts**: Zoom, pan, and export functionality
- **Data Export**: Built-in export capabilities for chart data

## Installation

```bash
npm install
```

## Usage

Start the server:
```bash
npm start
```

Open your browser to `http://localhost:3000` to view the live visualization.

## Visualization

The viewer displays:
- Real-time price changes for market assets
- Best bid/ask prices on an interactive time-series chart
- Color-coded series by market
- 60-second rolling window of data
- Range selector (1 minute, 5 minutes, or all data)
- Live message log panel