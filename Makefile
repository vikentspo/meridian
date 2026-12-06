PYTHONPATH := src
export PYTHONPATH

.PHONY: demo test bench sample

demo:
	python3 -m meridian demo

test:
	python3 -m unittest discover -s tests -v

bench:
	python3 -m meridian bench --n 8000 --assets 400 --repeats 3 --out docs/bench-result.json

sample:
	python3 -m meridian sample --out samples/world.jsonl
