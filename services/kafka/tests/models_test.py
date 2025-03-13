from unittest.mock import MagicMock
from faker import Faker
from faker.providers import lorem

from src.models import Publisher, FileFormatFactory, FileFormat, TextMessage


def test_file_format_avro():
    client = MagicMock()
    file_format = FileFormatFactory.get("avro")
    generator = Publisher(
        client=client, format=file_format(namespace="test", type="record", name="test")
    )
    fake = Faker()
    fake.add_provider(lorem)
    generator.publish(
        topic="test",
        message=TextMessage(fake.sentence),
        message_params={"nb_words": 15},
        max_time=2,
    )


def test_file_format_json():
    client = MagicMock()
    file_format = FileFormatFactory.get("json")
    generator = Publisher(client=client, format=file_format)
    fake = Faker()
    fake.add_provider(lorem)
    generator.publish(
        topic="test",
        message=TextMessage(fake.sentence),
        message_params={"nb_words": 15},
        max_time=2,
    )
