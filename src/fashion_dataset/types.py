from enum import StrEnum
from typing import NewType

ProductId = NewType("ProductId", int)


class Split(StrEnum):
    TRAIN = "train"
    VALIDATION = "validation"
    TEST = "test"


class QuarantineReason(StrEnum):
    NO_IMAGE = "no_image"
    UNREADABLE_IMAGE = "unreadable_image"
    DUPLICATE_IMAGE = "duplicate_image"
    CONFLICTING_DUPLICATE = "conflicting_duplicate"


class Gender(StrEnum):
    MEN = "Men"
    WOMEN = "Women"
    UNISEX = "Unisex"
    BOYS = "Boys"
    GIRLS = "Girls"


class Season(StrEnum):
    SUMMER = "Summer"
    FALL = "Fall"
    WINTER = "Winter"
    SPRING = "Spring"


class MasterCategory(StrEnum):
    APPAREL = "Apparel"
    ACCESSORIES = "Accessories"
    FOOTWEAR = "Footwear"
    PERSONAL_CARE = "Personal Care"
    FREE_ITEMS = "Free Items"
    SPORTING_GOODS = "Sporting Goods"
    HOME = "Home"


class Usage(StrEnum):
    CASUAL = "Casual"
    SPORTS = "Sports"
    ETHNIC = "Ethnic"
    FORMAL = "Formal"
    SMART_CASUAL = "Smart Casual"
    PARTY = "Party"
    TRAVEL = "Travel"
