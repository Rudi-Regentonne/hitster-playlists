mod checker;
use crate::checker::Checker;
use crate::checker::check_set;
use crate::record::ParsedRecord;
use crate::record::Record;
use log::warn;
use rayon::iter::IntoParallelIterator;
use rayon::iter::ParallelIterator;
mod csv_parser;
mod record;
mod song;
mod spotify;
use clap::Parser;
use log::{error, info};
use qrcode::QrCode;
use qrcode::render::unicode;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// Path to the CSV file containing the playlists
    #[arg(short, long, default_value = "playlists.csv")]
    playlists: String,
    /// Output folder for the updated playlists
    #[arg(short, long, default_value = "playlists/")]
    output_folder: String,
    /// Input folder containing the original playlists
    #[arg(short, long, default_value = "playlists/")]
    input_folder: String,
    /// List of files to check
    #[arg(short, long)]
    file: Vec<String>,
    /// Update metadata of songs
    #[arg(short, long)]
    metadata: bool,
    /// Check availability of songs
    #[arg(short, long)]
    availability: bool,
    /// Update Video urls of songs to given location
    #[arg(short, long)]
    update_urls: bool,
    /// Countrycode for checking the urls
    #[arg(short, long, default_value = "DE")]
    country: String,
    /// Validate the hash and videoid of the songs in the playlists
    #[arg(short, long)]
    validate: bool,
    /// Set the logging level (error, warn, info, debug, trace)
    #[arg(short, long, default_value = "info")]
    log_level: String,
    /// Check spotify.json for new sets and add them to playlists.csv
    #[arg(short, long)]
    spotify: bool,
    /// Path to spotify.json
    #[arg(long, default_value = "spotify.json")]
    spotify_json: String,
    /// Only list new sets from spotify.json without fetching or writing files
    #[arg(long)]
    dry_run: bool,
    /// Show a QR code in the console for a card from the CSV playlists (random if --file/--card omitted)
    #[arg(long)]
    qr: bool,
    /// Card number to show when using --qr (e.g. 1 or 00001)
    #[arg(long)]
    card: Option<u32>,
}

fn random_index(len: usize) -> usize {
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
        ^ (std::process::id() as u64).rotate_left(17);
    let mut z = seed.wrapping_add(0x9e3779b97f4a7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^= z >> 31;
    (z as usize) % len
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or(&args.log_level))
        .init();

    let error_count = AtomicUsize::new(0);

    if args.spotify {
        let spotify = spotify::Spotify::from_json(&args.spotify_json)?;
        if args.dry_run {
            let existing_sets = Record::get_sets(&args.playlists)?;
            let (new_sets, updated_sets) =
                spotify.find_changes(&existing_sets, &args.output_folder);

            if new_sets.is_empty() && updated_sets.is_empty() {
                info!("No new or updated sets found in {}", args.spotify_json);
            }
            if !new_sets.is_empty() {
                println!(
                    "Found {} new set(s) in {}:",
                    new_sets.len(),
                    args.spotify_json
                );
                for gs in new_sets {
                    println!(
                        "  {} -> {} ({} cards)",
                        gs.filename(),
                        gs.display_name(),
                        gs.gameset_data.cards.len()
                    );
                }
            }
            if !updated_sets.is_empty() {
                println!(
                    "Found {} updated set(s) in {}:",
                    updated_sets.len(),
                    args.spotify_json
                );
                for u in updated_sets {
                    println!(
                        "  {} -> {} (csv: {} cards, json: {} cards, +{} missing, -{} extra)",
                        u.gameset.filename(),
                        u.gameset.display_name(),
                        u.existing_cards,
                        u.gameset.gameset_data.cards.len(),
                        u.missing_cards.len(),
                        u.extra_cards.len()
                    );
                }
            }
            return Ok(());
        }
        spotify
            .sync_new_sets(&args.playlists, &args.output_folder)
            .await?;
        return Ok(());
    }

    let all_sets = Record::get_sets(&args.playlists)?;

    let sets: Vec<Record> = if args.file.is_empty() {
        all_sets
    } else {
        let wanted: HashSet<String> = args
            .file
            .iter()
            .map(|f| {
                std::path::Path::new(f)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(f.as_str())
                    .to_string()
            })
            .collect();
        let filtered: Vec<Record> = all_sets
            .into_iter()
            .filter(|set| wanted.contains(&set.file))
            .collect();
        if filtered.is_empty() {
            warn!(
                "No playlist files in '{}' matched: {:?}",
                args.playlists, args.file
            );
        }
        filtered
    };

    if args.qr {
        if sets.is_empty() {
            return Err("No matching playlist files found in playlists.csv".into());
        }

        let mut candidates = Vec::new();
        for set in &sets {
            let parsed = ParsedRecord::from_record(set.clone(), &args.input_folder);
            for song in parsed.songs {
                if let Some(target_card) = args.card {
                    if song.number != target_card {
                        continue;
                    }
                }
                candidates.push((set, song));
            }
        }

        if candidates.is_empty() {
            return Err(match args.card {
                Some(c) => format!("No card {:05} found in the selected CSV playlist(s)", c).into(),
                None => "No cards found in the selected CSV playlist(s)".into(),
            });
        }

        let (set, song) = &candidates[random_index(candidates.len())];
        let hitster_url = set.card_qr_url(song.number);
        let qr_target = hitster_url.as_deref().unwrap_or(song.url.as_str());

        let code = QrCode::new(qr_target.as_bytes())?;
        // Invert modules so dark modules stay dark on dark terminal backgrounds.
        let rendered = code
            .render::<unicode::Dense1x2>()
            .dark_color(unicode::Dense1x2::Light)
            .light_color(unicode::Dense1x2::Dark)
            .quiet_zone(true)
            .build();

        println!("Game:    {}", set.game);
        println!("File:    {}", set.file);
        println!("Card:    {:05}", song.number);
        println!("Artist:  {}", song.artist);
        println!("Title:   {}", song.title);
        println!("Year:    {}", song.year);
        println!("YouTube: {}", song.url);
        if let Some(url) = &hitster_url {
            println!("URL:     {}", url);
        } else {
            println!(
                "URL:     {} (no SKU in filename '{}', encoding YouTube URL)",
                qr_target, set.file
            );
        }
        println!("\n{}", rendered);
        return Ok(());
    }

    if args.validate {
        sets.clone().into_par_iter().for_each(|record| {
            if !check_set(&record.file, &args.input_folder) {
                error_count.fetch_add(1, Ordering::SeqCst);
            }
        });
    }
    if args.metadata || args.availability || args.update_urls {
        let checker = Checker::new();
        let mut parsed_sets: Vec<(Record, ParsedRecord)> = Vec::new();

        for set in sets {
            info!("Loading: {}", set.game);
            let parsed = ParsedRecord::from_record(set.clone(), &args.input_folder);
            if parsed.songs.is_empty() {
                warn!("No songs found for {} - skipping", set.game);
                error_count.fetch_add(1, Ordering::SeqCst);
                continue;
            }

            if !parsed.validate_urls() {
                error_count.fetch_add(1, Ordering::SeqCst);
            }

            parsed_sets.push((set, parsed));
        }

        if args.metadata {
            for (_set, parsed) in &mut parsed_sets {
                let n = checker.update_metadata(&mut parsed.songs).await?;
                if n > 0 {
                    info!("Updated metadata for {n} songs in {}", parsed.file);
                    parsed.write_songs_csv(&args.output_folder)?;
                }
            }
        }

        if args.availability || args.update_urls {
            let mut seen_ids: HashSet<String> = HashSet::new();
            let mut unique_ids: Vec<String> = Vec::new();

            for (_set, parsed) in &parsed_sets {
                for song in &parsed.songs {
                    if let Some(id) = song.get_yt_id() {
                        if seen_ids.insert(id.clone()) {
                            unique_ids.push(id);
                        }
                    }
                }
            }

            info!(
                "Checking availability of {} distinct songs across {} sets",
                unique_ids.len(),
                parsed_sets.len()
            );

            let mut unavailable_ids: HashSet<String> = HashSet::new();
            for chunk in unique_ids.chunks(50) {
                let id_refs: Vec<&str> = chunk.iter().map(|s| s.as_str()).collect();
                match checker.check_availability(id_refs, &args.country).await {
                    Ok(results) => {
                        for (id, is_available) in results {
                            if !is_available {
                                unavailable_ids.insert(id);
                            }
                        }
                    }
                    Err(e) => {
                        error!("API availability check failed: {e}");
                        std::process::exit(1);
                    }
                }
            }

            // Cache replacements so a blocked song shared across playlists is only searched once
            let mut replacement_cache: HashMap<String, (String, String)> = HashMap::new();

            for (set, parsed) in &mut parsed_sets {
                let mut modified = false;

                for song in &mut parsed.songs {
                    let Some(id) = song.get_yt_id() else {
                        continue;
                    };

                    if !unavailable_ids.contains(&id) {
                        continue;
                    }

                    info!(
                        "BLOCKED in {} ({}): {} - {} ({})",
                        args.country, set.game, song.artist, song.title, song.url
                    );
                    error_count.fetch_add(1, Ordering::SeqCst);

                    if args.update_urls {
                        if let Some((new_url, new_title)) = replacement_cache.get(&id) {
                            song.url = new_url.clone();
                            song.youtube_title = new_title.clone();
                            song.hashed = song.generate_hash();
                            info!("Reused cached Url: {}", song.url);
                            modified = true;
                        } else {
                            match checker.update_song_url(song).await {
                                Ok(true) => {
                                    replacement_cache
                                        .insert(id, (song.url.clone(), song.youtube_title.clone()));
                                    info!("New Url: {}", song.url);
                                    modified = true;
                                }
                                Ok(false) => {}
                                Err(e) => {
                                    if modified {
                                        parsed.write_songs_csv(&args.output_folder)?;
                                    }
                                    error!("{e}");
                                    std::process::exit(1);
                                }
                            }
                        }
                    }
                }

                if modified {
                    parsed.write_songs_csv(&args.output_folder)?;
                }
            }
        }
    }
    let final_errors = error_count.load(Ordering::SeqCst);
    if final_errors > 0 {
        std::process::exit(1);
    }
    Ok(())
}
