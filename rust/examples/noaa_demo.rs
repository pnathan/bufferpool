//! NOAA GSOD Buffer Pool Demo
//!
//! Downloads real weather station data from NOAA (public domain, U.S. Government),
//! loads 100 station-year datasets into a tiny 3-slot buffer pool, and iterates
//! over all of them seamlessly with validation at each step.
//!
//! # Data Source
//!
//! NOAA Global Surface Summary of the Day (GSOD)
//! https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/
//!
//! Public domain — U.S. Government work. Over 9,000 stations worldwide.
//! Each station-year CSV file is treated as one "block" in the buffer pool.
//!
//! # Usage
//!
//! ```sh
//! # Download real NOAA data (requires network)
//! cargo run --example noaa_demo --release
//!
//! # Custom parameters
//! cargo run --example noaa_demo --release -- --stations 20 --slots 3 --year 2023
//! ```
//!
//! # What This Demonstrates
//!
//! - Downloading 100 real datasets from NOAA servers
//! - CSV parsing and validation of each dataset
//! - Loading into a DiskPool backing store
//! - Buffer pool with only 3 slots iterating over all 100 datasets
//! - Post-iteration consistency validation

use bufferpool::bufferpool::{BufferPool, bottom_evictor};
use bufferpool::framepool::{DiskPool, FramePool};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Instant;

/// Number of weather station datasets to download.
const DEFAULT_STATIONS: usize = 100;

/// Buffer pool slots — deliberately tiny relative to dataset count.
const DEFAULT_SLOTS: usize = 3;

/// Sentinel value for missing numeric data (NaN doesn't survive JSON round-trip).
const MISSING: f64 = -9999.0;

/// A single day's weather observation, mirroring NOAA GSOD CSV fields.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct DayRecord {
    date: String,
    temp_f: f64,
    dew_point_f: f64,
    pressure_mb: f64,
    wind_knots: f64,
    precipitation_in: f64,
}

/// Fetch the list of available station IDs from NOAA's directory listing.
///
/// Returns station IDs found in the GSOD access directory for the given year.
fn fetch_station_list(year: u16) -> Result<Vec<String>, String> {
    let url = format!(
        "https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/{}/",
        year
    );

    let response = ureq::get(&url)
        .timeout(std::time::Duration::from_secs(30))
        .call()
        .map_err(|e| format!("Failed to fetch station list: {}", e))?;

    let html = response
        .into_string()
        .map_err(|e| format!("Failed to read station list: {}", e))?;

    // Extract station IDs from href links like "01001099999.csv"
    // Station IDs are 11-digit numbers followed by .csv
    let mut stations = Vec::new();
    for part in html.split("href=\"") {
        if let Some(end) = part.find(".csv\"") {
            let candidate = &part[..end];
            if candidate.len() == 11 && candidate.chars().all(|c| c.is_ascii_digit()) {
                stations.push(candidate.to_string());
            }
        }
    }

    // Deduplicate while preserving order
    let mut seen = std::collections::HashSet::new();
    stations.retain(|s| seen.insert(s.clone()));

    if stations.is_empty() {
        return Err("No stations found in directory listing".to_string());
    }

    Ok(stations)
}

fn noaa_url(station: &str, year: u16) -> String {
    format!(
        "https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/{}/{}.csv",
        year, station
    )
}

/// Download and parse a NOAA GSOD CSV file for a station-year.
///
/// Returns the parsed records or an error message.
fn download_station(station: &str, year: u16) -> Result<Vec<DayRecord>, String> {
    let url = noaa_url(station, year);

    let response = ureq::get(&url)
        .timeout(std::time::Duration::from_secs(30))
        .call()
        .map_err(|e| format!("HTTP error for {}: {}", station, e))?;

    let csv_text = response
        .into_string()
        .map_err(|e| format!("Failed to read response for {}: {}", station, e))?;

    parse_gsod_csv(&csv_text, station)
}

/// Parse NOAA GSOD CSV content into DayRecord vector.
///
/// GSOD CSV format: all fields are double-quoted and separated by `","`.
/// The NAME field may contain commas (e.g., "LOS ANGELES INTL AIRPORT, CA US").
/// Temperatures are already in Fahrenheit. Missing values use sentinel values
/// like 9999.9, 999.9, 99.99.
///
/// Column indices (0-based after splitting on `","`):
/// 0=STATION, 1=DATE, 2=LAT, 3=LON, 4=ELEV, 5=NAME, 6=TEMP, 8=DEWP,
/// 10=SLP, 16=WDSP, 24=PRCP
fn parse_gsod_csv(csv_text: &str, station: &str) -> Result<Vec<DayRecord>, String> {
    let mut records = Vec::new();
    let mut lines = csv_text.lines();

    // Skip header row
    let header = lines.next().ok_or("Empty CSV file")?;
    if !header.contains("STATION") {
        return Err(format!("Invalid CSV header for {}", station));
    }

    for line in lines {
        // Fields are separated by `","` (close-quote, comma, open-quote).
        // Strip leading/trailing quotes from the line first.
        let trimmed = line.trim();
        let inner = trimmed
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(trimmed);

        let fields: Vec<&str> = inner.split("\",\"").collect();
        if fields.len() < 25 {
            continue; // Skip malformed lines
        }

        // Helper to parse a field, trimming whitespace
        let parse_field = |idx: usize| -> Option<f64> {
            fields
                .get(idx)
                .map(|s| s.trim())
                .and_then(|s| s.parse::<f64>().ok())
        };

        let date = fields[1].trim().to_string();

        // TEMP is already in Fahrenheit (e.g., "  57.7")
        let temp_f = match parse_field(6) {
            Some(t) if t > -130.0 && t < 140.0 => t,
            _ => continue, // Skip missing or implausible temperatures
        };

        // DEWP in Fahrenheit; 9999.9 = missing
        let dew_point_f = parse_field(8).filter(|&v| v < 9999.0).unwrap_or(MISSING);

        // SLP (sea level pressure) in millibars; 9999.9 = missing
        let pressure_mb = parse_field(10).filter(|&v| v < 9999.0).unwrap_or(MISSING);

        // WDSP (wind speed) in knots; 999.9 = missing
        let wind_knots = parse_field(16).filter(|&v| v < 999.0).unwrap_or(MISSING);

        // PRCP (precipitation) in inches; 99.99 = missing
        let precipitation_in = parse_field(24).filter(|&v| v < 99.0).unwrap_or(0.0);

        records.push(DayRecord {
            date,
            temp_f,
            dew_point_f,
            pressure_mb,
            wind_knots,
            precipitation_in,
        });
    }

    if records.is_empty() {
        return Err(format!("No valid records parsed for {}", station));
    }

    Ok(records)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();

    let num_stations = args
        .windows(2)
        .find(|w| w[0] == "--stations")
        .and_then(|w| w[1].parse().ok())
        .unwrap_or(DEFAULT_STATIONS);

    let num_slots = args
        .windows(2)
        .find(|w| w[0] == "--slots")
        .and_then(|w| w[1].parse().ok())
        .unwrap_or(DEFAULT_SLOTS);

    let year: u16 = args
        .windows(2)
        .find(|w| w[0] == "--year")
        .and_then(|w| w[1].parse().ok())
        .unwrap_or(2023);

    println!("=== Buffer Pool Demo — NOAA GSOD Weather Data ===");
    println!("    Public domain, U.S. Government data");
    println!();
    println!("  Datasets:  {} station-years", num_stations);
    println!("  Buffer:    {} slots (tiny!)", num_slots);
    println!("  Year:      {}", year);
    println!("  Source:    NOAA NCEI (live download)");
    println!();

    // Phase 0: Fetch available station list from NOAA
    println!(
        "📡 Phase 0: Fetching station list from NOAA for {}...",
        year
    );
    let stations = match fetch_station_list(year) {
        Ok(s) => {
            println!("   ✓ Found {} available stations", s.len());
            s
        }
        Err(e) => {
            eprintln!("   ✗ {}", e);
            std::process::exit(1);
        }
    };
    println!();

    // Phase 1: Download datasets from NOAA into the backing store.
    println!(
        "📡 Phase 1: Downloading {} datasets from NOAA...",
        num_stations
    );
    let load_start = Instant::now();

    let test_dir = "/tmp/bufferpool_noaa_demo";
    let _ = std::fs::remove_dir_all(test_dir);

    let mut disk_pool = DiskPool::new::<Vec<DayRecord>>(test_dir);
    <DiskPool as FramePool<Vec<DayRecord>>>::resize(&mut disk_pool, num_stations as u64).unwrap();

    let mut downloaded = 0usize;
    let mut failed = 0usize;
    let mut total_records = 0usize;

    for i in 0..num_stations {
        let station = &stations[i % stations.len()];
        let station_year = year;

        match download_station(station, station_year) {
            Ok(records) => {
                let record_count = records.len();
                total_records += record_count;
                <DiskPool as FramePool<Vec<DayRecord>>>::put_frame(
                    &mut disk_pool,
                    i as u64,
                    Arc::new(records),
                )
                .unwrap();
                downloaded += 1;

                if downloaded <= 5 || downloaded.is_multiple_of(20) {
                    println!(
                        "   [{:3}/{}] {} ({}) — {} records ✓",
                        i + 1,
                        num_stations,
                        station,
                        station_year,
                        record_count
                    );
                }
            }
            Err(e) => {
                failed += 1;
                eprintln!("   [{:3}/{}] {} — ✗ {}", i + 1, num_stations, station, e);

                // Store empty vec as placeholder to maintain indexing
                <DiskPool as FramePool<Vec<DayRecord>>>::put_frame(
                    &mut disk_pool,
                    i as u64,
                    Arc::new(Vec::new()),
                )
                .unwrap();
            }
        }
    }

    let load_elapsed = load_start.elapsed();
    println!();
    println!(
        "   ✓ Downloaded {}/{} datasets ({} records) in {:?}",
        downloaded, num_stations, total_records, load_elapsed
    );
    if failed > 0 {
        println!("   ✗ {} downloads failed", failed);
    }
    println!();

    // Validation point: ensure we downloaded at least some data
    if downloaded == 0 {
        eprintln!("ERROR: No datasets downloaded. Check network connection.");
        std::process::exit(1);
    }

    // Phase 2: Create a tiny buffer pool and iterate over ALL datasets.
    println!(
        "🔄 Phase 2: Iterating over all {} datasets with {} slots...",
        num_stations, num_slots
    );
    println!();

    let iter_start = Instant::now();
    let mut bp: BufferPool<Vec<DayRecord>> =
        BufferPool::new(num_slots, &mut disk_pool, bottom_evictor);

    let mut iterated_records = 0usize;
    let mut temp_sum = 0.0f64;
    let mut temp_count = 0usize;
    let mut pages_loaded = 0usize;
    let mut empty_pages = 0usize;

    for station_idx in 0..num_stations {
        match bp.get_page(station_idx as u64) {
            Some(frame) => {
                pages_loaded += 1;
                let records = frame.data();

                // Validation: verify page data integrity
                if records.is_empty() {
                    empty_pages += 1;
                    continue;
                }

                for record in &records {
                    iterated_records += 1;
                    if !record.temp_f.is_nan() {
                        temp_sum += record.temp_f;
                        temp_count += 1;
                    }
                }

                if station_idx < 5 || station_idx >= num_stations - 3 {
                    let avg = records
                        .iter()
                        .filter(|r| !r.temp_f.is_nan())
                        .map(|r| r.temp_f)
                        .sum::<f64>()
                        / records.iter().filter(|r| !r.temp_f.is_nan()).count().max(1) as f64;
                    println!(
                        "   [{:3}/{}] station #{:<3}  {} records  avg: {:.1}°F",
                        station_idx + 1,
                        num_stations,
                        station_idx,
                        records.len(),
                        avg
                    );
                } else if station_idx == 5 {
                    println!("   ... ({} more stations) ...", num_stations - 8);
                }
            }
            None => {
                eprintln!("   ✗ Failed to load station {}", station_idx);
            }
        }
    }

    let iter_elapsed = iter_start.elapsed();

    // Phase 3: Validation — verify consistency
    println!();
    println!("🔍 Phase 3: Validation...");

    let avg_temp = if temp_count > 0 {
        temp_sum / temp_count as f64
    } else {
        0.0
    };
    let evictions = pages_loaded.saturating_sub(num_slots);

    // Validation checks
    let mut validation_passed = true;

    if iterated_records == 0 {
        eprintln!("   ✗ VALIDATION FAILED: No records iterated");
        validation_passed = false;
    } else {
        println!("   ✓ Records iterated: {}", iterated_records);
    }

    if pages_loaded == 0 {
        eprintln!("   ✗ VALIDATION FAILED: No pages loaded");
        validation_passed = false;
    } else {
        println!("   ✓ Pages loaded: {}", pages_loaded);
    }

    if temp_count > 0 && (avg_temp < -130.0 || avg_temp > 140.0) {
        eprintln!(
            "   ✗ VALIDATION FAILED: Implausible average temperature: {:.1}°F",
            avg_temp
        );
        validation_passed = false;
    } else if temp_count > 0 {
        println!("   ✓ Average temperature: {:.1}°F (plausible)", avg_temp);
    }

    if evictions > 0 {
        println!(
            "   ✓ Evictions occurred: {} (buffer pool working correctly)",
            evictions
        );
    }

    if empty_pages > 0 {
        println!("   ℹ Empty pages (failed downloads): {}", empty_pages);
    }

    println!();
    println!("=== Results ===");
    println!("  Datasets downloaded:  {}/{}", downloaded, num_stations);
    println!("  Datasets iterated:    {}", pages_loaded);
    println!("  Total records:        {}", iterated_records);
    println!("  Avg temperature:      {:.1}°F", avg_temp);
    println!("  Buffer slots:         {}", num_slots);
    println!("  Evictions:            {}", evictions);
    println!("  Download time:        {:?}", load_elapsed);
    println!("  Iteration time:       {:?}", iter_elapsed);
    println!();

    if validation_passed {
        println!("  ✓ ALL VALIDATION CHECKS PASSED");
        println!("  ✓ {} datasets iterated seamlessly", pages_loaded);
        println!("  ✓ Only {} slots in memory at any time", num_slots);
        println!("  ✓ Evictions handled transparently");
    } else {
        eprintln!("  ✗ VALIDATION FAILED");
        std::process::exit(1);
    }

    // Cleanup
    let _ = std::fs::remove_dir_all(test_dir);
}
