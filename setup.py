from setuptools import find_packages, setup


def readme():
    with open('README.md', encoding='utf-8') as f:
        return f.read()


setup(
    name="aiq-datasets",
    install_requires=[
        "mysql-connector-python>=8.0.14",
        "openpyxl",
        "pandas",
        "PyMySQL",
        "requests>=2.20",
        "SQLAlchemy",
        "tqdm",
        "xlrd",
    ],
    package_data={"aiq_tushare": ["sql/*.sql"]},
    entry_points={"console_scripts": ["aiq-tushare=aiq_tushare.cli:main"]},
    packages=find_packages(exclude=(
        'tests',
        'tools',
        'docs',
        'examples',
        'requirements',
        '*.egg-info',
    )),
    author="darrenwang",
    author_email="wangyang9113@gmail.com",
    description="aiq datasets",
    long_description=readme(),
    long_description_content_type="text/markdown",
    classifiers=[
        "Intended Audience :: Developers",
        "Programming Language :: Python :: 3",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
    ],
    python_requires=">=3.6"
)
