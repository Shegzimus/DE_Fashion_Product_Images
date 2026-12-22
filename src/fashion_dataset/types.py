from enum import StrEnum
from typing import NewType

ProductId = NewType("ProductId", int)


class Split(StrEnum):
    TRAIN = "train"
    VALIDATION = "validation"
    TEST = "test"
