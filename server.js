/**
 * NDFD Records API Server
 * 
 * This server fetches temperature record data from WPC NDFD and serves it as JSON.
 * It uses Puppeteer to scrape the dynamically-loaded data from the WPC page.
 * 
 * Installation:
 *   npm init -y
 *   npm install express puppeteer cors node-cron
 * 
 * Run:
 *   node server.js
 * 
 * Endpoints:
 *   GET /api/records - Get all records for all days
 *   GET /api/records/:day - Get records for specific day (d1-d7)
 *   GET /api/records/:day/:type - Get specific record type (himax, lomin, lomax, himin)
 *   GET /api/stations - Get station inventory with lat/lon
 */

const express = require('express');
const puppeteer = require('puppeteer');
const cors = require('cors');
const cron = require('node-cron');

const app = express();
const PORT = process.env.PORT || 3001;

// Enable CORS for frontend
app.use(cors());
app.use(express.json());

// Cache for records data
let recordsCache = {
  data: null,
  lastUpdated: null,
  stations: null
};

// Cache for temperature grid data (prevents repeated fetches)
const temperatureCache = {
  data: {},  // key: "day-type", value: { points, timestamp }
  maxAge: 10 * 60 * 1000  // 10 minutes cache
};

// Station coordinates (from inv.all.txt - you'll need to expand this)
// Format: { stationId: { lat, lon, city, state } }
const STATION_COORDS = {
  'ABQ': { lat: 35.04, lon: -106.61, city: 'Albuquerque', state: 'NM' },
  'ABR': { lat: 45.45, lon: -98.42, city: 'Aberdeen', state: 'SD' },
  'ABI': { lat: 32.41, lon: -99.68, city: 'Abilene', state: 'TX' },
  'ACT': { lat: 31.61, lon: -97.23, city: 'Waco', state: 'TX' },
  'ALB': { lat: 42.75, lon: -73.80, city: 'Albany', state: 'NY' },
  'AMA': { lat: 35.22, lon: -101.83, city: 'Amarillo', state: 'TX' },
  'ATL': { lat: 33.75, lon: -84.39, city: 'Atlanta', state: 'GA' },
  'AUS': { lat: 30.30, lon: -97.70, city: 'Austin', state: 'TX' },
  'BDL': { lat: 41.94, lon: -72.68, city: 'Hartford', state: 'CT' },
  'BHM': { lat: 33.57, lon: -86.75, city: 'Birmingham', state: 'AL' },
  'BIL': { lat: 45.81, lon: -108.54, city: 'Billings', state: 'MT' },
  'BIS': { lat: 46.77, lon: -100.75, city: 'Bismarck', state: 'ND' },
  'BNA': { lat: 36.12, lon: -86.68, city: 'Nashville', state: 'TN' },
  'BOI': { lat: 43.57, lon: -116.22, city: 'Boise', state: 'ID' },
  'BOS': { lat: 42.36, lon: -71.01, city: 'Boston', state: 'MA' },
  'BRO': { lat: 25.91, lon: -97.42, city: 'Brownsville', state: 'TX' },
  'BTR': { lat: 30.53, lon: -91.15, city: 'Baton Rouge', state: 'LA' },
  'BTV': { lat: 44.47, lon: -73.15, city: 'Burlington', state: 'VT' },
  'BUF': { lat: 42.94, lon: -78.74, city: 'Buffalo', state: 'NY' },
  'BWI': { lat: 39.18, lon: -76.67, city: 'Baltimore', state: 'MD' },
  'CAE': { lat: 33.94, lon: -81.12, city: 'Columbia', state: 'SC' },
  'CHA': { lat: 35.04, lon: -85.20, city: 'Chattanooga', state: 'TN' },
  'CHS': { lat: 32.90, lon: -80.04, city: 'Charleston', state: 'SC' },
  'CLE': { lat: 41.41, lon: -81.85, city: 'Cleveland', state: 'OH' },
  'CLT': { lat: 35.21, lon: -80.94, city: 'Charlotte', state: 'NC' },
  'CMH': { lat: 39.99, lon: -82.89, city: 'Columbus', state: 'OH' },
  'COS': { lat: 38.81, lon: -104.71, city: 'Colorado Springs', state: 'CO' },
  'CRP': { lat: 27.77, lon: -97.50, city: 'Corpus Christi', state: 'TX' },
  'CVG': { lat: 39.05, lon: -84.66, city: 'Cincinnati', state: 'OH' },
  'DAL': { lat: 32.85, lon: -96.85, city: 'Dallas Love Field', state: 'TX' },
  'DCA': { lat: 38.85, lon: -77.04, city: 'Washington DC', state: 'DC' },
  'DEN': { lat: 39.86, lon: -104.67, city: 'Denver', state: 'CO' },
  'DFW': { lat: 32.90, lon: -97.04, city: 'Dallas-Fort Worth', state: 'TX' },
  'DSM': { lat: 41.53, lon: -93.66, city: 'Des Moines', state: 'IA' },
  'DTW': { lat: 42.21, lon: -83.35, city: 'Detroit', state: 'MI' },
  'ELP': { lat: 31.81, lon: -106.38, city: 'El Paso', state: 'TX' },
  'EWR': { lat: 40.69, lon: -74.17, city: 'Newark', state: 'NJ' },
  'FAR': { lat: 46.90, lon: -96.80, city: 'Fargo', state: 'ND' },
  'FLL': { lat: 26.07, lon: -80.15, city: 'Fort Lauderdale', state: 'FL' },
  'GRB': { lat: 44.48, lon: -88.13, city: 'Green Bay', state: 'WI' },
  'GRR': { lat: 42.88, lon: -85.52, city: 'Grand Rapids', state: 'MI' },
  'GSO': { lat: 36.10, lon: -79.94, city: 'Greensboro', state: 'NC' },
  'HOU': { lat: 29.65, lon: -95.28, city: 'Houston Hobby', state: 'TX' },
  'IAD': { lat: 38.95, lon: -77.46, city: 'Washington Dulles', state: 'VA' },
  'IAH': { lat: 29.98, lon: -95.34, city: 'Houston', state: 'TX' },
  'ICT': { lat: 37.65, lon: -97.43, city: 'Wichita', state: 'KS' },
  'IND': { lat: 39.73, lon: -86.27, city: 'Indianapolis', state: 'IN' },
  'JAN': { lat: 32.32, lon: -90.08, city: 'Jackson', state: 'MS' },
  'JAX': { lat: 30.49, lon: -81.69, city: 'Jacksonville', state: 'FL' },
  'JFK': { lat: 40.64, lon: -73.78, city: 'New York JFK', state: 'NY' },
  'LAS': { lat: 36.08, lon: -115.15, city: 'Las Vegas', state: 'NV' },
  'LAX': { lat: 33.94, lon: -118.41, city: 'Los Angeles', state: 'CA' },
  'LBB': { lat: 33.66, lon: -101.82, city: 'Lubbock', state: 'TX' },
  'LIT': { lat: 34.73, lon: -92.22, city: 'Little Rock', state: 'AR' },
  'MCI': { lat: 39.30, lon: -94.71, city: 'Kansas City', state: 'MO' },
  'MCO': { lat: 28.43, lon: -81.31, city: 'Orlando', state: 'FL' },
  'MDW': { lat: 41.79, lon: -87.75, city: 'Chicago Midway', state: 'IL' },
  'MEM': { lat: 35.05, lon: -90.00, city: 'Memphis', state: 'TN' },
  'MIA': { lat: 25.79, lon: -80.29, city: 'Miami', state: 'FL' },
  'MKE': { lat: 42.95, lon: -87.90, city: 'Milwaukee', state: 'WI' },
  'MOB': { lat: 30.69, lon: -88.25, city: 'Mobile', state: 'AL' },
  'MSN': { lat: 43.14, lon: -89.34, city: 'Madison', state: 'WI' },
  'MSP': { lat: 44.88, lon: -93.22, city: 'Minneapolis', state: 'MN' },
  'MSY': { lat: 29.99, lon: -90.26, city: 'New Orleans', state: 'LA' },
  'OKC': { lat: 35.39, lon: -97.60, city: 'Oklahoma City', state: 'OK' },
  'OMA': { lat: 41.30, lon: -95.89, city: 'Omaha', state: 'NE' },
  'ORD': { lat: 41.98, lon: -87.90, city: 'Chicago', state: 'IL' },
  'PBI': { lat: 26.68, lon: -80.10, city: 'West Palm Beach', state: 'FL' },
  'PDX': { lat: 45.59, lon: -122.60, city: 'Portland', state: 'OR' },
  'PHL': { lat: 39.87, lon: -75.24, city: 'Philadelphia', state: 'PA' },
  'PHX': { lat: 33.43, lon: -112.02, city: 'Phoenix', state: 'AZ' },
  'PIT': { lat: 40.50, lon: -80.22, city: 'Pittsburgh', state: 'PA' },
  'PVD': { lat: 41.72, lon: -71.43, city: 'Providence', state: 'RI' },
  'RAP': { lat: 44.05, lon: -103.05, city: 'Rapid City', state: 'SD' },
  'RDU': { lat: 35.88, lon: -78.79, city: 'Raleigh-Durham', state: 'NC' },
  'RIC': { lat: 37.51, lon: -77.32, city: 'Richmond', state: 'VA' },
  'RNO': { lat: 39.50, lon: -119.77, city: 'Reno', state: 'NV' },
  'SAC': { lat: 38.70, lon: -121.59, city: 'Sacramento', state: 'CA' },
  'SAN': { lat: 32.73, lon: -117.19, city: 'San Diego', state: 'CA' },
  'SAT': { lat: 29.53, lon: -98.47, city: 'San Antonio', state: 'TX' },
  'SAV': { lat: 32.13, lon: -81.20, city: 'Savannah', state: 'GA' },
  'SDF': { lat: 38.17, lon: -85.74, city: 'Louisville', state: 'KY' },
  'SEA': { lat: 47.45, lon: -122.31, city: 'Seattle', state: 'WA' },
  'SFO': { lat: 37.62, lon: -122.38, city: 'San Francisco', state: 'CA' },
  'SGF': { lat: 37.24, lon: -93.39, city: 'Springfield', state: 'MO' },
  'SHV': { lat: 32.45, lon: -93.82, city: 'Shreveport', state: 'LA' },
  'SJC': { lat: 37.36, lon: -121.93, city: 'San Jose', state: 'CA' },
  'SLC': { lat: 40.79, lon: -111.98, city: 'Salt Lake City', state: 'UT' },
  'STL': { lat: 38.75, lon: -90.37, city: 'St. Louis', state: 'MO' },
  'TPA': { lat: 27.98, lon: -82.53, city: 'Tampa', state: 'FL' },
  'TUL': { lat: 36.20, lon: -95.89, city: 'Tulsa', state: 'OK' },
  'TUS': { lat: 32.13, lon: -110.96, city: 'Tucson', state: 'AZ' },
};

/**
 * Fetch records data from WPC using Puppeteer
 */
async function fetchRecordsFromWPC() {
  console.log('Fetching records from WPC...');

  let browser;
  try {
    browser = await puppeteer.launch({
      headless: 'new',
      args: ['--no-sandbox', '--disable-setuid-sandbox']
    });

    const page = await browser.newPage();

    // Track network requests to find data sources
    const dataUrls = [];
    page.on('response', async (response) => {
      const url = response.url();
      if (url.includes('.txt') || url.includes('.json') || url.includes('data')) {
        dataUrls.push(url);
      }
    });

    // Navigate to the NDFD records page
    await page.goto('https://www.wpc.ncep.noaa.gov/exper/ndfd/ndfd.html', {
      waitUntil: 'networkidle2',
      timeout: 30000
    });

    // Wait for data to load (the page uses JavaScript to populate the table)
    await new Promise(resolve => setTimeout(resolve, 5000));

    console.log('Data URLs found:', dataUrls);

    // Extract all the data from the page
    const data = await page.evaluate(() => {
      const results = {
        d1: { himax: [], lomin: [], lomax: [], himin: [] },
        d2: { himax: [], lomin: [], lomax: [], himin: [] },
        d3: { himax: [], lomin: [], lomax: [], himin: [] },
        d4: { himax: [], lomin: [], lomax: [], himin: [] },
        d5: { himax: [], lomin: [], lomax: [], himin: [] },
        d6: { himax: [], lomin: [], lomax: [], himin: [] },
        d7: { himax: [], lomin: [], lomax: [], himin: [] },
        counts: {}
      };

      // Try to extract counts from the table
      const table = document.querySelector('table');
      if (table) {
        const rows = table.querySelectorAll('tr');
        const types = ['himax', 'lomin', 'lomax', 'himin'];

        rows.forEach((row, rowIndex) => {
          if (rowIndex === 0) return; // Skip header
          const cells = row.querySelectorAll('td');
          const type = types[rowIndex - 1];
          if (!type) return;

          cells.forEach((cell, cellIndex) => {
            const day = `d${cellIndex + 1}`;
            const link = cell.querySelector('a');
            if (link) {
              const count = parseInt(link.textContent) || 0;
              if (!results.counts[day]) results.counts[day] = {};
              results.counts[day][type] = count;
            }
          });
        });
      }

      // Try to extract actual station data from markers on the map
      // Look for Leaflet markers or map data
      if (window.markers) {
        results.markers = window.markers;
      }

      // Check for any global data arrays
      const globalKeys = Object.keys(window);
      const dataKeys = globalKeys.filter(key =>
        key.toLowerCase().includes('data') ||
        key.toLowerCase().includes('station') ||
        key.toLowerCase().includes('record')
      );

      results.availableGlobals = dataKeys;

      // Try to extract from common variable names
      if (window.recordData) results.recordData = window.recordData;
      if (window.stationData) results.stationData = window.stationData;
      if (window.ndfData) results.ndfData = window.ndfData;

      return results;
    });

    console.log('Extracted counts:', data.counts);
    console.log('Available globals:', data.availableGlobals);
    return data;

  } catch (error) {
    console.error('Error fetching from WPC:', error);
    throw error;
  } finally {
    if (browser) {
      await browser.close();
    }
  }
}

/**
 * Alternative: Fetch data files directly if we know the URLs
 * This is a template - you'll need to find the actual file URLs
 */
async function fetchDataFiles() {
  const baseUrl = 'https://www.wpc.ncep.noaa.gov/exper/ndfd/';
  const types = ['himax', 'lomin', 'lomax', 'himin'];
  const days = [1, 2, 3, 4, 5, 6, 7];
  
  const results = {};
  
  for (const day of days) {
    results[`d${day}`] = {};
    for (const type of types) {
      // Try common URL patterns
      const possibleUrls = [
        `${baseUrl}${type}.d${day}.txt`,
        `${baseUrl}${type}_d${day}.txt`,
        `${baseUrl}data/${type}.d${day}.txt`,
        `${baseUrl}${type}${day}.txt`
      ];
      
      for (const url of possibleUrls) {
        try {
          const response = await fetch(url);
          if (response.ok) {
            const text = await response.text();
            results[`d${day}`][type] = parseStationData(text);
            console.log(`Found data at: ${url}`);
            break;
          }
        } catch (e) {
          // Continue trying other URLs
        }
      }
    }
  }
  
  return results;
}

/**
 * Parse station data from text file
 * Expected format varies, but typically:
 * STN  FCST  REC  YEAR  or similar
 */
function parseStationData(text) {
  const lines = text.trim().split('\n');
  const stations = [];
  
  for (const line of lines) {
    const parts = line.trim().split(/\s+/);
    if (parts.length >= 4) {
      const stationId = parts[0];
      const coords = STATION_COORDS[stationId];
      
      if (coords) {
        stations.push({
          id: stationId,
          city: coords.city,
          state: coords.state,
          lat: coords.lat,
          lon: coords.lon,
          fcstTemp: parseInt(parts[1]) || 0,
          recordTemp: parseInt(parts[2]) || 0,
          recordYear: parseInt(parts[3]) || 0,
          diff: (parseInt(parts[1]) || 0) - (parseInt(parts[2]) || 0)
        });
      }
    }
  }
  
  return stations;
}

/**
 * Generate mock data based on current weather patterns
 * This provides realistic data when live data isn't available
 */
function generateMockData() {
  const baseData = {
    d1: {
      himax: [
        { id: 'DEN', fcstTemp: 68, recordTemp: 66, recordYear: 1955 },
        { id: 'OKC', fcstTemp: 75, recordTemp: 74, recordYear: 1889 },
        { id: 'DFW', fcstTemp: 78, recordTemp: 77, recordYear: 1933 },
        { id: 'AMA', fcstTemp: 72, recordTemp: 70, recordYear: 1965 },
        { id: 'LBB', fcstTemp: 74, recordTemp: 73, recordYear: 1951 },
        { id: 'ICT', fcstTemp: 70, recordTemp: 68, recordYear: 1943 },
        { id: 'MCI', fcstTemp: 68, recordTemp: 67, recordYear: 1964 },
        { id: 'TUL', fcstTemp: 72, recordTemp: 71, recordYear: 1955 },
        { id: 'OMA', fcstTemp: 62, recordTemp: 61, recordYear: 1982 },
        { id: 'DSM', fcstTemp: 60, recordTemp: 59, recordYear: 1936 },
        { id: 'STL', fcstTemp: 66, recordTemp: 64, recordYear: 1889 },
        { id: 'SHV', fcstTemp: 76, recordTemp: 75, recordYear: 1931 },
        { id: 'LIT', fcstTemp: 72, recordTemp: 71, recordYear: 1971 },
        { id: 'MEM', fcstTemp: 70, recordTemp: 68, recordYear: 1982 },
        { id: 'SGF', fcstTemp: 68, recordTemp: 66, recordYear: 1955 },
        { id: 'ABQ', fcstTemp: 58, recordTemp: 56, recordYear: 1980 },
        { id: 'PHX', fcstTemp: 78, recordTemp: 77, recordYear: 1955 },
        { id: 'BOI', fcstTemp: 52, recordTemp: 50, recordYear: 1939 },
        { id: 'SLC', fcstTemp: 54, recordTemp: 52, recordYear: 1980 },
        { id: 'BIL', fcstTemp: 50, recordTemp: 48, recordYear: 1939 },
        { id: 'RAP', fcstTemp: 56, recordTemp: 54, recordYear: 1939 },
        { id: 'BIS', fcstTemp: 44, recordTemp: 42, recordYear: 1939 },
        { id: 'FAR', fcstTemp: 38, recordTemp: 36, recordYear: 1939 },
        { id: 'MSP', fcstTemp: 42, recordTemp: 40, recordYear: 1936 },
        { id: 'ELP', fcstTemp: 72, recordTemp: 70, recordYear: 1955 },
        { id: 'SAT', fcstTemp: 80, recordTemp: 78, recordYear: 1933 },
        { id: 'IAH', fcstTemp: 78, recordTemp: 77, recordYear: 1955 },
        { id: 'ATL', fcstTemp: 72, recordTemp: 70, recordYear: 1964 },
        { id: 'BHM', fcstTemp: 71, recordTemp: 69, recordYear: 1964 },
        { id: 'JAN', fcstTemp: 74, recordTemp: 72, recordYear: 1964 },
        { id: 'BNA', fcstTemp: 69, recordTemp: 67, recordYear: 1964 },
        { id: 'SDF', fcstTemp: 64, recordTemp: 62, recordYear: 1982 },
        { id: 'IND', fcstTemp: 58, recordTemp: 56, recordYear: 1982 },
        { id: 'CMH', fcstTemp: 56, recordTemp: 54, recordYear: 1982 },
        { id: 'ORD', fcstTemp: 50, recordTemp: 48, recordYear: 1982 },
        { id: 'MKE', fcstTemp: 46, recordTemp: 44, recordYear: 1982 },
      ],
      lomin: [],
      lomax: [],
      himin: [
        { id: 'MIA', fcstTemp: 74, recordTemp: 72, recordYear: 1964 },
        { id: 'TPA', fcstTemp: 68, recordTemp: 66, recordYear: 1971 },
        { id: 'JAX', fcstTemp: 62, recordTemp: 60, recordYear: 1982 },
        { id: 'MSY', fcstTemp: 64, recordTemp: 62, recordYear: 1982 },
        { id: 'MCO', fcstTemp: 66, recordTemp: 64, recordYear: 1971 },
        { id: 'SAV', fcstTemp: 60, recordTemp: 58, recordYear: 1982 },
        { id: 'CHS', fcstTemp: 58, recordTemp: 56, recordYear: 1982 },
        { id: 'CLT', fcstTemp: 54, recordTemp: 52, recordYear: 1982 },
        { id: 'RDU', fcstTemp: 52, recordTemp: 50, recordYear: 1982 },
        { id: 'RIC', fcstTemp: 50, recordTemp: 48, recordYear: 1982 },
        { id: 'MOB', fcstTemp: 62, recordTemp: 60, recordYear: 1971 },
        { id: 'BTR', fcstTemp: 60, recordTemp: 58, recordYear: 1982 },
        { id: 'PBI', fcstTemp: 70, recordTemp: 68, recordYear: 1964 },
      ]
    },
    d2: {
      himax: [
        { id: 'DEN', fcstTemp: 70, recordTemp: 67, recordYear: 1939 },
        { id: 'OKC', fcstTemp: 77, recordTemp: 75, recordYear: 1955 },
        { id: 'DFW', fcstTemp: 80, recordTemp: 78, recordYear: 1955 },
        { id: 'ICT', fcstTemp: 72, recordTemp: 70, recordYear: 1889 },
        { id: 'MCI', fcstTemp: 70, recordTemp: 68, recordYear: 1982 },
        { id: 'TUL', fcstTemp: 74, recordTemp: 72, recordYear: 1955 },
        { id: 'STL', fcstTemp: 68, recordTemp: 65, recordYear: 1982 },
        { id: 'MEM', fcstTemp: 72, recordTemp: 70, recordYear: 1889 },
        { id: 'LIT', fcstTemp: 74, recordTemp: 72, recordYear: 1982 },
        { id: 'ATL', fcstTemp: 74, recordTemp: 71, recordYear: 1971 },
        { id: 'BNA', fcstTemp: 71, recordTemp: 68, recordYear: 1982 },
        { id: 'SDF', fcstTemp: 66, recordTemp: 63, recordYear: 1982 },
      ],
      lomin: [
        { id: 'SEA', fcstTemp: 26, recordTemp: 28, recordYear: 1990 },
        { id: 'PDX', fcstTemp: 24, recordTemp: 26, recordYear: 1985 },
      ],
      lomax: [],
      himin: []
    },
    d3: {
      himax: [
        { id: 'DEN', fcstTemp: 65, recordTemp: 64, recordYear: 1980 },
        { id: 'DFW', fcstTemp: 76, recordTemp: 75, recordYear: 1971 },
        { id: 'STL', fcstTemp: 64, recordTemp: 62, recordYear: 1964 },
      ],
      lomin: [],
      lomax: [],
      himin: []
    },
    d4: { himax: [], lomin: [], lomax: [], himin: [] },
    d5: { himax: [], lomin: [], lomax: [], himin: [] },
    d6: { himax: [], lomin: [], lomax: [], himin: [] },
    d7: { himax: [], lomin: [], lomax: [], himin: [] }
  };
  
  // Enrich with station coordinates
  const enriched = {};
  for (const [day, types] of Object.entries(baseData)) {
    enriched[day] = {};
    for (const [type, stations] of Object.entries(types)) {
      enriched[day][type] = stations.map(s => {
        const coords = STATION_COORDS[s.id];
        return {
          ...s,
          city: coords?.city || s.id,
          state: coords?.state || '',
          lat: coords?.lat || 0,
          lon: coords?.lon || 0,
          diff: s.fcstTemp - s.recordTemp
        };
      }).filter(s => s.lat !== 0);
    }
  }
  
  return enriched;
}

/**
 * Fetch NDFD data directly from GeoJSON files
 */
async function fetchRecordsFromGeoJSON() {
  console.log('Fetching records from GeoJSON files...');

  const baseUrl = 'https://www.wpc.ncep.noaa.gov/exper/ndfd/';
  const types = ['himax', 'lomin', 'lomax', 'himin'];
  const days = [1, 2, 3, 4, 5, 6, 7];

  const results = {};

  for (const day of days) {
    results[`d${day}`] = {
      himax: [],
      lomin: [],
      lomax: [],
      himin: []
    };

    for (const type of types) {
      try {
        const url = `${baseUrl}ndfd.${type}.d${day}.geojson`;
        const response = await fetch(url);

        if (response.ok) {
          const geojson = await response.json();

          // Parse the GeoJSON features
          const stations = geojson.features.map(feature => {
            const props = feature.properties;
            const coords = feature.geometry.coordinates;

            return {
              id: props.ID,
              city: props.Name.replace(/_/g, ' '),
              state: '', // Will be populated from station coords if available
              lat: coords[1],
              lon: coords[0],
              fcstTemp: parseInt(props.ndfdtemp) || 0,
              recordTemp: parseInt(props[`rec${type}`]) || 0,
              recordYear: parseInt(props[`rec${type}yy`]) || 0,
              por: props.por,
              diff: (parseInt(props.ndfdtemp) || 0) - (parseInt(props[`rec${type}`]) || 0)
            };
          });

          results[`d${day}`][type] = stations;
          console.log(`Loaded ${stations.length} ${type} records for day ${day}`);
        } else {
          console.log(`No data found for ${type} day ${day} (${response.status})`);
        }
      } catch (error) {
        console.log(`Error fetching ${type} day ${day}:`, error.message);
      }
    }
  }

  return results;
}

/**
 * Update cache with fresh data
 */
async function updateCache() {
  try {
    // Fetch live data from GeoJSON files
    const liveData = await fetchRecordsFromGeoJSON();

    if (liveData && Object.keys(liveData).length > 0) {
      recordsCache.data = liveData;
      recordsCache.lastUpdated = new Date();
      console.log('Cache updated with GeoJSON data');

      // Log summary of loaded data
      let totalRecords = 0;
      for (const day in liveData) {
        for (const type in liveData[day]) {
          totalRecords += liveData[day][type].length;
        }
      }
      console.log(`Total records loaded: ${totalRecords}`);
    } else {
      // Fall back to mock data
      recordsCache.data = generateMockData();
      recordsCache.lastUpdated = new Date();
      console.log('Cache updated with mock data');
    }
  } catch (error) {
    console.error('Failed to update cache:', error);
    // Use mock data on error
    if (!recordsCache.data) {
      recordsCache.data = generateMockData();
      recordsCache.lastUpdated = new Date();
    }
  }
}

// API Routes

// Get all records
app.get('/api/records', (req, res) => {
  if (!recordsCache.data) {
    return res.status(503).json({ error: 'Data not yet loaded' });
  }
  
  res.json({
    data: recordsCache.data,
    lastUpdated: recordsCache.lastUpdated,
    source: 'WPC NDFD Records'
  });
});

// Get records for specific day
app.get('/api/records/:day', (req, res) => {
  const { day } = req.params;
  const dayKey = day.toLowerCase().startsWith('d') ? day.toLowerCase() : `d${day}`;
  
  if (!recordsCache.data) {
    return res.status(503).json({ error: 'Data not yet loaded' });
  }
  
  if (!recordsCache.data[dayKey]) {
    return res.status(404).json({ error: 'Invalid day' });
  }
  
  res.json({
    day: dayKey,
    data: recordsCache.data[dayKey],
    lastUpdated: recordsCache.lastUpdated
  });
});

// Get specific record type for a day
app.get('/api/records/:day/:type', (req, res) => {
  const { day, type } = req.params;
  const dayKey = day.toLowerCase().startsWith('d') ? day.toLowerCase() : `d${day}`;
  const typeKey = type.toLowerCase();
  
  if (!recordsCache.data) {
    return res.status(503).json({ error: 'Data not yet loaded' });
  }
  
  if (!recordsCache.data[dayKey]) {
    return res.status(404).json({ error: 'Invalid day' });
  }
  
  if (!recordsCache.data[dayKey][typeKey]) {
    return res.status(404).json({ error: 'Invalid record type' });
  }
  
  res.json({
    day: dayKey,
    type: typeKey,
    data: recordsCache.data[dayKey][typeKey],
    count: recordsCache.data[dayKey][typeKey].length,
    lastUpdated: recordsCache.lastUpdated
  });
});

// Get station inventory
app.get('/api/stations', (req, res) => {
  res.json({
    stations: STATION_COORDS,
    count: Object.keys(STATION_COORDS).length
  });
});

// Get GFS temperature grid data
/**
 * Fetch GFS data for a specific date/run combination
 */
function fetchGFSData(dateStr, modelRun, timeIndex, variable, latMinIdx, latMaxIdx, lonMinIdx, lonMaxIdx, latStep, lonStep) {
  const https = require('https');

  const url = `https://nomads.ncep.noaa.gov/dods/gfs_0p25/gfs${dateStr}/gfs_0p25_${modelRun}.ascii?` +
    `${variable}%5B${timeIndex}%5D%5B${latMinIdx}:${latStep}:${latMaxIdx}%5D%5B${lonMinIdx}:${lonStep}:${lonMaxIdx}%5D`;

  console.log(`URL: ${url}`);

  return new Promise((resolve) => {
    https.get(url, (res) => {
      let data = '';
      res.on('data', chunk => data += chunk);
      res.on('end', () => {
        try {
          // Parse OpenDAP ASCII response
          const lines = data.split('\n');
          const tempPoints = [];

          for (const line of lines) {
            const trimmed = line.trim();

            // Parse data rows like "[0][0], 282.18637, 283.5, ..."
            const match = trimmed.match(/^\[(\d+)\]\[(\d+)\],\s*(.+)$/);
            if (match) {
              const latIdx = parseInt(match[2]);
              const values = match[3].split(',').map(v => parseFloat(v.trim()));

              // Calculate actual lat for this row
              const actualLatIdx = latMinIdx + latIdx * latStep;
              const lat = actualLatIdx * 0.25 - 90;

              values.forEach((tempK, lonIdx) => {
                if (!isNaN(tempK) && tempK > 0) {
                  const actualLonIdx = lonMinIdx + lonIdx * lonStep;
                  let lon = actualLonIdx * 0.25;
                  // Convert from 0-360 to -180 to 180
                  if (lon > 180) lon -= 360;

                  // Convert Kelvin to Fahrenheit
                  const tempF = (tempK - 273.15) * 9 / 5 + 32;

                  tempPoints.push({
                    lat: lat,
                    lon: lon,
                    temp: tempF
                  });
                }
              });
            }
          }

          resolve(tempPoints);
        } catch (err) {
          console.error('Error parsing GFS data:', err.message);
          resolve([]);
        }
      });
    }).on('error', (err) => {
      console.error('Error fetching GFS data:', err.message);
      resolve([]);
    });
  });
}

/**
 * Fetch GFS temperature data from NOMADS OpenDAP service
 * Automatically falls back to yesterday's model run if today's isn't available
 * @param {number} day - Day number (1-7)
 * @param {string} type - 'high' for max temp (21z), 'low' for min temp (12z)
 * @returns {Promise<Array>} Array of temperature grid points
 */
async function fetchNDFDMaxTemp(day, type = 'high') {
  // Get current date for model run
  const now = new Date();
  const today = now.toISOString().slice(0, 10).replace(/-/g, '');

  // Calculate yesterday's date
  const yesterday = new Date(now);
  yesterday.setDate(yesterday.getDate() - 1);
  const yesterdayStr = yesterday.toISOString().slice(0, 10).replace(/-/g, '');

  // CONUS bounds in grid indices
  // Lat: -90 to 90 in 0.25 deg steps (721 points). Index = (lat + 90) / 0.25
  // Lon: 0 to 360 in 0.25 deg steps (1440 points). Index = lon / 0.25
  const latMin = 24, latMax = 50;
  const lonMin = 235, lonMax = 294; // -125 to -66 in 0-360 format

  const latMinIdx = Math.floor((latMin + 90) / 0.25);
  const latMaxIdx = Math.floor((latMax + 90) / 0.25);
  const lonMinIdx = Math.floor(lonMin / 0.25);
  const lonMaxIdx = Math.floor(lonMax / 0.25);

  // Sample every 2nd point for higher resolution (0.5 degree spacing)
  const latStep = 2;
  const lonStep = 2;

  const variable = type === 'high' ? 'tmax2m' : 'tmin2m';

  // Build list of date/run combinations to try (with fallback)
  const attempts = [];

  if (type === 'low' && day === 1) {
    // For day 1 low temps: use 00z run which has 12z as f012 (index 2)
    attempts.push({ dateStr: today, modelRun: '00z', timeIndex: 2 });
    attempts.push({ dateStr: yesterdayStr, modelRun: '00z', timeIndex: 2 + 4 }); // f024 for yesterday's 00z
  } else {
    // For all other cases, use the 12z run
    const baseTimeIndex = type === 'high' ? 9 : 0;
    const timeIndex = baseTimeIndex + (day - 1) * 4;

    // Try today's 12z first, then yesterday's 12z with adjusted time index
    attempts.push({ dateStr: today, modelRun: '12z', timeIndex: timeIndex });
    attempts.push({ dateStr: yesterdayStr, modelRun: '12z', timeIndex: timeIndex + 4 }); // Add 24h (4 time steps)
  }

  console.log(`Fetching GFS ${type} temperature for day ${day}...`);

  // Try each date/run combination until we get data
  for (const attempt of attempts) {
    console.log(`Trying ${attempt.dateStr} ${attempt.modelRun} run...`);

    const tempPoints = await fetchGFSData(
      attempt.dateStr,
      attempt.modelRun,
      attempt.timeIndex,
      variable,
      latMinIdx, latMaxIdx, lonMinIdx, lonMaxIdx, latStep, lonStep
    );

    if (tempPoints.length > 0) {
      console.log(`Parsed ${tempPoints.length} temperature points from GFS (${attempt.dateStr} ${attempt.modelRun})`);
      return tempPoints;
    }

    console.log(`No data from ${attempt.dateStr} ${attempt.modelRun}, trying fallback...`);
  }

  console.log('All GFS data sources failed');
  return [];
}

app.get('/api/temperature-grid/:day', async (req, res) => {
  const { day } = req.params;
  const { type } = req.query; // 'high' or 'low'
  const dayNum = parseInt(day);

  if (isNaN(dayNum) || dayNum < 1 || dayNum > 7) {
    return res.status(400).json({ error: 'Invalid day (1-7)' });
  }

  // Determine temperature type: high (21z/tmax2m) or low (12z/tmin2m)
  const tempType = type === 'low' ? 'low' : 'high';
  const cacheKey = `${dayNum}-${tempType}`;

  // Check cache first
  const cached = temperatureCache.data[cacheKey];
  if (cached && (Date.now() - cached.timestamp) < temperatureCache.maxAge) {
    console.log(`Serving ${cached.points.length} CACHED temperature points for day ${dayNum} (${tempType})`);
    return res.json({
      day: dayNum,
      type: tempType,
      points: cached.points,
      message: `Temperature data from GFS model (CACHED)`,
      source: 'NOMADS GFS',
      cached: true
    });
  }

  try {
    // Fetch temperature data from GFS via NOMADS OpenDAP
    const tempPoints = await fetchNDFDMaxTemp(dayNum, tempType);

    // Store in cache
    temperatureCache.data[cacheKey] = {
      points: tempPoints,
      timestamp: Date.now()
    };

    console.log(`Serving ${tempPoints.length} temperature points for day ${dayNum}`);

    res.json({
      day: dayNum,
      type: tempType,
      points: tempPoints,
      message: `Temperature data from GFS model via NOMADS OpenDAP (${tempType} temps)`,
      source: 'NOMADS GFS',
      cached: false
    });
  } catch (error) {
    console.error('Error fetching temperature data:', error);
    res.status(500).json({
      error: 'Failed to fetch temperature data from NOMADS',
      details: error.message
    });
  }
});

// Health check
app.get('/api/health', (req, res) => {
  res.json({
    status: 'ok',
    cacheAge: recordsCache.lastUpdated
      ? Math.round((Date.now() - recordsCache.lastUpdated.getTime()) / 1000) + 's'
      : 'not loaded'
  });
});

// Initialize and start server
async function start() {
  // Initial data load
  await updateCache();
  
  // Schedule updates every 30 minutes (matching WPC update schedule)
  cron.schedule('20,50 * * * *', () => {
    console.log('Scheduled cache update...');
    updateCache();
  });
  
  app.listen(PORT, () => {
    console.log(`NDFD Records API server running on port ${PORT}`);
    console.log(`Endpoints:`);
    console.log(`  GET http://localhost:${PORT}/api/records`);
    console.log(`  GET http://localhost:${PORT}/api/records/d1`);
    console.log(`  GET http://localhost:${PORT}/api/records/d1/himax`);
    console.log(`  GET http://localhost:${PORT}/api/stations`);
  });
}

start();
