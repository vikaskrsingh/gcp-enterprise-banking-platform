import setuptools

setuptools.setup(
    name="banking-dataflow-pipelines",
    version="1.0.0",
    install_requires=[
        "apache-beam[gcp]>=2.54.0",
        "pydantic>=2.5.0",
        "google-cloud-aiplatform>=1.42.0",
    ],
    packages=setuptools.find_packages(),
)

