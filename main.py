from dotenv import load_dotenv
import argparse

from src.consumers.router import consume_events
from src.producers.inference import publish_inference_events
from src.producers.persist import publish_random_events
from src.producers.poison import publish_poison_events

load_dotenv()

# CLOCK HELPERS
# utc_now() → written into Kafka.
# event_time() → read back (JSON first, Kafka timestamp if old messages have no field).


def main() -> None:
        
    parser = argparse.ArgumentParser()
    parser.add_argument(
    "-r", "--random",
    action="store_true",
    help="Publish random events in a loop (sometimes repeats ids to try idempotency)",
    )
    parser.add_argument(
    "--inference",
    action="store_true",
    help="Publish inference (quote) requests in a loop",
    )
    parser.add_argument(
    "--poison",
    action="store_true",
    help="Publish poison events in a loop (sometimes repeats ids to try idempotency and some unknown types)",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("-p", "--publish", action="store_true",
                      help="Only publish events")
    mode.add_argument("-c", "--consume", action="store_true",
                      help="Only consume events")
    parser.add_argument(
        "--group-id",
        help="Consumer group id (defaults to KAFKA_GROUP_ID)",
    )
    parser.add_argument(
        "--offset-reset",
        choices=("earliest", "latest"),
        default="earliest",
        help="Where a consumer group without committed offsets starts",
    )
    args = parser.parse_args()

    if args.inference:
        try:
            publish_inference_events()
        except KeyboardInterrupt:
            print("\n✓ Stopped producing inference events")
        return

    if args.poison:
        try:
            publish_poison_events()
        except KeyboardInterrupt:
            print("\n✓ Stopped producing poison events")
        return

    if args.random or args.publish:
        try:
            publish_random_events()
        except KeyboardInterrupt:
            print("\n✓ Stopped producing")
        return
    

    if args.consume:
        consume_events(
            group_id=args.group_id,
            offset_reset=args.offset_reset,
        )
        return
    
    parser.print_help()


if __name__ == "__main__":
    main()