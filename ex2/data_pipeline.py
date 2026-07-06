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


class ExportPlugin(typing.Protocol):

    def process_output(
        self, data: list
    ) -> None:
        ...


class CSVExportPlugin:

    def process_output(
        self, data: list
    ) -> None:
        csv_line: str = ",".join(value for _, value in data)
        print("CSV Output:")
        print(csv_line)


class JSONExportPlugin:

    def process_output(
        self, data: list
    ) -> None:
        pairs: list = [
            f'"item_{rank}": "{value}"'
            for rank, value in data
        ]
        json_str: str = "{" + ", ".join(pairs) + "}"
        print("JSON Output:")
        print(json_str)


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

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        for proc in self._processors:
            collected: list = []
            for _ in range(nb):
                if proc.get_remaining() == 0:
                    break
                collected.append(proc.output())
            if collected:
                plugin.process_output(collected)


def main() -> None:
    print("=== Code Nexus - Data Pipeline ===")

    print("\nInitialize Data Stream...")
    stream: DataStream = DataStream()
    stream.print_processors_stats()

    print("\nRegistering Processors")
    num_proc: NumericProcessor = NumericProcessor()
    txt_proc: TextProcessor = TextProcessor()
    log_proc: LogProcessor = LogProcessor()
    stream.register_processor(num_proc)
    stream.register_processor(txt_proc)
    stream.register_processor(log_proc)

    batch1: list = [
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
    print(f"\nSend first batch of data on stream: {batch1}")
    stream.process_stream(batch1)
    stream.print_processors_stats()

    print("\nSend 3 processed data from each processor to a CSV plugin:")
    stream.output_pipeline(3, CSVExportPlugin())
    stream.print_processors_stats()

    batch2: list = [
        21,
        ["I love AI", "LLMs are wonderful", "Stay healthy"],
        [
            {"log_level": "ERROR",
             "log_message": "500 server crash"},
            {"log_level": "NOTICE",
             "log_message": "Certificate expires in 10 days"},
        ],
        [32, 42, 64, 84, 128, 168],
        "World hello",
    ]
    print(f"\nSend another batch of data: {batch2}")
    stream.process_stream(batch2)
    stream.print_processors_stats()

    print("\nSend 5 processed data from each processor to a JSON plugin:")
    stream.output_pipeline(5, JSONExportPlugin())
    stream.print_processors_stats()


main()
