mod cli_utils;
mod consume;
mod count;
mod howl;
mod sniff;

use crate::cli_utils::BrokerAndOptionalTopic;
use crate::cli_utils::KafkaOption;
use crate::consume::ConsumeConfig;
use crate::count::count;
use crate::howl::{EventMessageConfig, HowlConfig, VETO_COUNT, howl};
use crate::sniff::sniff;
use clap::{Parser, Subcommand};
use cli_utils::{BrokerAndTopic, parse_broker_spec, parse_broker_spec_optional_topic};
use std::path::PathBuf;

fn positive_f32(s: &str) -> Result<f32, String> {
    let val = s.parse::<f32>().map_err(|e| format!("{}", e))?;
    if val > 0.0 {
        Ok(val)
    } else {
        Err(format!("{} is not above zero", s))
    }
}

#[derive(Parser, Debug)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
    #[command(flatten)]
    verbosity: clap_verbosity_flag::Verbosity,
}

#[derive(Subcommand, Debug)]
enum Commands {
    #[command(alias = "listen")] // for muscle memory's sake...
    /// Consume from a topic and deserialise messages. Optionally specify a number of messages to consume.
    Consume {
        /// topic name, including broker and port. format: broker:port/topic
        #[arg(value_parser = parse_broker_spec)]
        topic: BrokerAndTopic,
        /// Partition - default is all partitions or if using offset/timestamp default is 0.
        #[arg(short, long)]
        partition: Option<i32>,
        #[arg(short, long)]
        filter: Option<String>,
        /// Timestamp to consume from
        #[arg(short, long, conflicts_with = "offset")]
        timestamp: Option<i64>,
        /// Offset to consume from
        #[arg(short, long, conflicts_with = "timestamp")]
        offset: Option<i64>,
        /// Stop printing after x messages
        #[arg(short, long)]
        messages: Option<i64>,
        /// Print last x messages on topic
        #[arg(short, long, conflicts_with_all = ["offset","timestamp","messages","filter"])]
        last: Option<i64>,
        /// Show message key
        #[arg(long, action=clap::ArgAction::SetTrue)]
        key: bool,
        /// Print using terse format (just schema ID and length)
        #[arg(long, action=clap::ArgAction::SetTrue)]
        terse: bool,
        /// Additonal Kafka options
        #[arg(short = 'X', long)]
        kafka_config: Option<Vec<KafkaOption>>,
    },
    /// Print broker/topic metadata.
    Sniff {
        /// The broker to look at metadata. Optionally suffixed with a topic name to filter to that topic.
        #[arg(value_parser = parse_broker_spec_optional_topic)]
        broker: BrokerAndOptionalTopic,
        // Additonal command line arguments
        #[arg(short = 'X', long)]
        kafka_config: Option<Vec<KafkaOption>>,
    },
    /// Produce fake runs and other data in the streaming pipeline
    Howl {
        /// Kafka Broker URL, including port
        broker: String,
        /// topic prefix to use eg. INSTNAME
        topic_prefix: String,
        /// Events per ev44 to simulate
        #[arg(short, long, default_value = "100")]
        events_per_message: u32,
        /// Number of ev44 per frame to simulate
        #[arg(short, long, default_value = "20")]
        messages_per_frame: u32,
        /// Frames per second to simulate
        #[arg(short, long, default_value = "1")]
        frames_per_second: u32,
        /// Frames to take before beginning new run (0 to run forever)
        #[arg(long, default_value = "0")]
        frames_per_run: u32,
        /// Time-of-flight peak (ns)
        #[arg(long, default_value = "10000000.0")]
        tof_peak: f32,
        /// Time-of-flight sigma (ns)
        #[arg(long, default_value = "2000000.0")]
        tof_sigma: f32,
        /// Minimum detector ID
        #[arg(long, default_value = "0")]
        det_min: i32,
        /// Maximum detector ID
        #[arg(long, default_value = "1000")]
        det_max: i32,
        /// Enabled vetoes
        #[arg(long, num_args = 0..VETO_COUNT+1, value_delimiter = ' ')]
        enabled_vetoes: Vec<bool>,
        /// Veto probabilities
        #[arg(long, num_args = 0..VETO_COUNT+1, value_delimiter = ' ', requires="enabled_vetoes")]
        veto_probability: Vec<f64>,
        /// Veto names
        #[arg(long, num_args = 0..VETO_COUNT+1, value_delimiter = ' ')]
        veto_names: Vec<String>,
        /// Enable howl fast mode (Disables randomised ev44 blob generation)
        #[arg(long, action=clap::ArgAction::SetTrue)]
        fast: bool,
        /// Whether to abort runs when sending run stops
        #[arg(long, action=clap::ArgAction::SetTrue)]
        abort_runs: bool,
        /// Read a NeXus structure from the specified file.
        #[arg(short = 's', long)]
        nexus_structure_path: Option<PathBuf>,
        /// Optionally specify the instrument name for run starts
        #[arg(short = 'i', long)]
        instrument: Option<String>,
        // Additonal command line arguments
        #[arg(short = 'X', long)]
        kafka_config: Option<Vec<KafkaOption>>,
        // How long to sleep between run starts and stops
        #[arg(short = 'S', long, requires("frames_per_run"), value_parser = positive_f32)]
        sleep_between_runs_s: Option<f32>,
    },
    /// Count topic data rates
    Count {
        /// topic name, including broker and port. format: broker:port/topic
        #[arg(value_parser = parse_broker_spec)]
        topic: BrokerAndTopic,
        /// Data information print intervals (s)
        #[arg[long, default_value = "1"]]
        message_interval: u64,
        /// Additonal command line arguments
        #[arg(short = 'X', long)]
        kafka_config: Option<Vec<KafkaOption>>,
    },
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    env_logger::Builder::new()
        .filter_level(cli.verbosity.into())
        .format_timestamp_micros()
        .init();

    match cli.command {
        Commands::Consume {
            topic,
            partition,
            filter,
            messages,
            offset,
            last,
            timestamp,
            key,
            terse,
            kafka_config,
        } => consume::consume(&ConsumeConfig {
            topic: &topic,
            partition,
            filter: &filter,
            num_messages: messages,
            offset,
            last,
            timestamp,
            key,
            terse,
            kafka_config,
        }),
        Commands::Sniff {
            broker,
            kafka_config,
        } => sniff(&broker, kafka_config),
        Commands::Howl {
            broker,
            topic_prefix,
            events_per_message,
            messages_per_frame,
            frames_per_second,
            frames_per_run,
            tof_peak,
            tof_sigma,
            det_min,
            det_max,
            veto_probability,
            enabled_vetoes,
            veto_names,
            fast,
            abort_runs,
            nexus_structure_path,
            instrument,
            kafka_config,
            sleep_between_runs_s,
        } => howl(&HowlConfig {
            kafka_config,
            broker: &broker,
            event_topic: &format!("{topic_prefix}_rawEvents"),
            run_info_topic: &format!("{topic_prefix}_runInfo"),
            veto_config_topic: &format!("{topic_prefix}_vetoConfig"),
            messages_per_frame,
            frames_per_second,
            frames_per_run,
            event_message_config: &EventMessageConfig {
                events_per_message,
                tof_peak,
                tof_sigma,
                det_min,
                det_max,
            },
            veto_probability,
            enabled_vetoes,
            veto_names,
            fast,
            abort_runs,
            nexus_structure_path,
            sleep_between_runs_s,
            instrument: instrument.unwrap_or(topic_prefix),
        }),
        Commands::Count {
            topic,
            message_interval,
            kafka_config,
        } => {
            count(topic, message_interval, kafka_config).await;
        }
    }
}
