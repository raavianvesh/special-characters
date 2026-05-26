"""Entry point for running the validator as a module: python -m validator"""

from validator.special_characters import validate_schema

if __name__ == "__main__":
    validate_schema()
