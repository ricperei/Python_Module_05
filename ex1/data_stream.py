import abc
import typing


class DataProcessor(abc.ABC):

    def __init__(self) -> None:
        self._storage: list = []
        self._rank: int = 0
        self._total: int = 0

    @abc.abstractmethod
    def validate(self, data: typing.Any) -> bool:
        pass

    @abc.abstractmethod
    def ingest(self, data: typing.Any) -> None:
        pass

    def output(self) -> tuple:
        if not self._storage:
            raise IndexError("No data to output")
        rank, value = self._storage.pop(0)
        return (rank, value)

    def get_name(self) -> str:
        return self.__class__.__name__

    def get_total(self) -> int:
        return self._total

    def get_remaining(self) -> int:
        return len(self._storage)


class NumericProcessor(DataProcessor):

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, (int, float)):
            return True
        if isinstance(data, list):
            return (
                len(data) > 0
                and all(isinstance(x, (int, float)) for x in data)
            )
        return False

    def ingest(
        self,
        data: typing.Union[int, float, list]
    ) -> None:
        if not self.validate(data):
            raise TypeError("Improper numeric data")
        items: list = data if isinstance(data, list) else [data]
        for item in items:
            self._storage.append((self._rank, str(item)))
            self._rank += 1
            self._total += 1


class TextProcessor(DataProcessor):

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            return (
                len(data) > 0
                and all(isinstance(x, str) for x in data)
            )
        return False

    def ingest(
        self,
        data: typing.Union[str, list]
    ) -> None:
        if not self.validate(data):
            raise TypeError("Improper text data")
        items: list = data if isinstance(data, list) else [data]
        for item in items:
            self._storage.append((self._rank, item))
            self._rank += 1
            self._total += 1


class LogProcessor(DataProcessor):

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, dict):
            return all(
                isinstance(k, str) and isinstance(v, str)
                for k, v in data.items()
            )
        if isinstance(data, list):
            return (
                len(data) > 0
                and all(
                    isinstance(d, dict) and all(
                        isinstance(k, str) and isinstance(v, str)
                        for k, v in d.items()
                    )
                    for d in data
                )
            )
        return False

    def ingest(
        self,
        data: typing.Union[dict, list]
    ) -> None:
        if not self.validate(data):
            raise TypeError("Improper log data")
        items: list = data if isinstance(data, list) else [data]
        for item in items:
            entry: str = item.get("log_level", "") + ": "
            entry += item.get("log_message", "")
            self._storage.append((self._rank, entry))
            self._rank += 1
            self._total += 1


class DataStream:

    def __init__(self) -> None:
        self._processors: list = []

    def register_processor(self, proc: DataProcessor) -> None:
        self._processors.append(proc)

    def process_stream(self, stream: list) -> None:
        for element in stream:
            routed: bool = False
            for proc in self._processors:
                if proc.validate(element):
                    proc.ingest(element)
                    routed = True
                    break
            if not routed:
                print(
                    f"DataStream error - Can't process element"
                    f" in stream: {element}"
                )

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self._processors:
            print("No processor found, no data")
            return
        for proc in self._processors:
            name: str = proc.get_name()
            total: int = proc.get_total()
            remaining: int = proc.get_remaining()
            print(
                f"{name}: total {total} items processed,"
                f" remaining {remaining} on processor"
            )


def main() -> None:
    print("=== Code Nexus - Data Stream ===")

    print("\nInitialize Data Stream...")
    stream: DataStream = DataStream()
    stream.print_processors_stats()

    print("\nRegistering Numeric Processor")
    num_proc: NumericProcessor = NumericProcessor()
    stream.register_processor(num_proc)

    batch: list = [
        "Hello world",
        [3.14, -1, 2.71],
        [
            {"log_level": "WARNING",
             "log_message": "Telnet access! Use ssh instead"},
            {"log_level": "INFO",
             "log_message": "User wil is connected"},
        ],
        42,
        ["Hi", "five"],
    ]
    print(f"\nSend first batch of data on stream: {batch}")
    stream.process_stream(batch)
    stream.print_processors_stats()

    print("\nRegistering other data processors")
    txt_proc: TextProcessor = TextProcessor()
    log_proc: LogProcessor = LogProcessor()
    stream.register_processor(txt_proc)
    stream.register_processor(log_proc)

    print("Send the same batch again")
    stream.process_stream(batch)
    stream.print_processors_stats()

    print(
        "\nConsume some elements from the data processors:"
        " Numeric 3, Text 2, Log 1"
    )
    for _ in range(3):
        num_proc.output()
    for _ in range(2):
        txt_proc.output()
    log_proc.output()
    stream.print_processors_stats()


main()
