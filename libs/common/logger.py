
import logging

def get_logger(name: str) -> logging.Logger:
    # logger configuration like level-type, time, message
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    # creating the looger name if not exists
    return logging.getLogger(name)
