from fraud_feast.repo import definitions
from fraud_feast.runtime import store


def main():
    store().apply(definitions())


if __name__ == "__main__":
    main()
