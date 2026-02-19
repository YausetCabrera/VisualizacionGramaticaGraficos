from dagster import asset

@asset
def dataset_test():
    return [1, 2, 3, 4, 5]

@asset
def test_final(dataset_test):
    return len(dataset_test)