"""The GPU worker: a process on another machine that takes classifier runs from its folder in the shared folder and runs them on that machine's Docker (`python -m social_data_pipeline.worker <its folder>`).

`protocol` holds the folder layout and the file formats both sides use, `container` the Docker argument lists, `run` the worker's loop.
"""
