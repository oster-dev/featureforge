import gc

from featureforge.service_api import freeze_startup_heap


def test_the_objects_of_the_start_leave_the_collections():
    frozen = gc.get_freeze_count()
    try:
        freeze_startup_heap()
        assert gc.get_freeze_count() > frozen
    finally:
        gc.unfreeze()
