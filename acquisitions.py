# -*- coding: utf-8 -*-
"""
Created on Sun Oct 4 2026
@name:   Trading Acquisition Application
@author: Jack Kirby Cook
@file:   applications/acquisitions.py

"""

import sys
import logging
import warnings
import numpy as np
import pandas as pd
from pathlib import Path
from datetime import datetime as Datetime
from datetime import timedelta as Timedelta

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path: sys.path.append(str(ROOT))
REPOSITORY = ROOT / "repository"
RESOURCES = ROOT / "resources"

from ibkr.contracts import IbkrContractDownloader
from ibkr.spots import IbkrOptionSpotsDownloader
from ibkr.subscription import IbkrSubscription
from ibkr.socket import IbkrSocket
from options import TenureCalculator, MarketCalculator, MoneynessCalculator, SanityFilter, ViabilityFilter, ViabilityMetrics
from options.settlements import SettlementCalculator
from options.forwards import ForwardCalculator, Forwarding
from options.greeks import GreekCalculator
from options.variances import VarianceCalculator, VarianceScreener, VarianceStandardizer
from options.localizing import PartitionCalculator, Localizing
from options.volatility import VolatilityCalculator
from options.valuations import ValuationCalculator
from finance.enumerations import Enumerations
from finance.dividends import Dividends
from finance.interest import Interest
from finance.querys import Querys
from support.surface import SurfaceCreator
from support.custom import DateRange
from support.pipeline import Errors

__version__ = "1.0.0"
__author__ = "Jack Kirby Cook"
__all__ = []
__copyright__ = "Copyright 2026, Jack Kirby Cook"
__license__ = "MIT License"


def main(*args, symbol, today, **kwargs):
    expires = DateRange.create([today + Timedelta(weeks=1), today + Timedelta(weeks=52)])
    forwarding = Forwarding(forward=0.05, discount=0.02, error=0.05)
    surfacing = ViabilityMetrics(forwardsigma=1.50, tightness=0.25, activity=0.10)
    hyperparams = dict(low=1e-4, high=5.0, tol=1e-10, iters=100)

#    localizing = Localizing.create(radius=(0.05, 0.12, 0.01), window=(1, 3, 1), coverage=(3, 10), limit=45/252)
#    trading = ViabilityMetrics(forwardsigma=0.75, tightness=0.15, activity=0.30)

    with IbkrSocket(host="127.0.0.1", port=7497, delay=1) as source:
        with IbkrSubscription(source, product=symbol) as subscription:
            dividends = subscription[symbol].dividends.predicted / int(Dividends["SPY"].frequency)
            interest = Interest.download(today)
            dividends = Dividends["SPY"].create(today, expires.minimum, expires.maximum, amount=dividends, interest=interest)

        settlement_calculator = SettlementCalculator(name="SettlementCalculator", today=today, zscore=1.5)
        contract_downloader = IbkrContractDownloader(name="ContractDownloader", source=source)
        option_downloader = IbkrOptionSpotsDownloader(name="OptionDownloader", source=source)
        sanity_filter = SanityFilter(name="SanityFilter", size=5)
        tenure_calculator = TenureCalculator(name="TenureCalculator", today=today)
        market_calculator = MarketCalculator(name="MarketCalculator")
        forward_calculator = ForwardCalculator(name="ForwardCalculator", forwarding=forwarding, samplesize=5, tightness=0.15)
        moneyness_calculator = MoneynessCalculator(name="MoneynessCalculator")
        viability_filter = ViabilityFilter(name="ViabilityFilter", metrics=surfacing)

        implied_calculator = VolatilityCalculator(name="VolatilityCalculator", algorithm=Enumerations.Algorithm.BLACK76, signature="market->implied", **hyperparams)
        greek_calculator = GreekCalculator(name="GreekCalculator", algorithm=Enumerations.Algorithm.BLACK76, signature="implied->delta,gamma,vega")
        variance_calculator = VarianceCalculator(name="VarianceCalculator", today=today)

#        partition_calculator = PartitionCalculator(name="PartitionCalculator", localizing=localizing, quality=50, overlap=0.80)
#        variance_screener = VarianceScreener(name="VarianceScreener", neighbors=25, threshold=5.0, floor=0.05)
#        surface_creator = SurfaceCreator(name="SurfaceCreator", columns="tau|mae|tiv", quantity=35, gridsize=100, samplesize=5)
#        variance_standardizer = VarianceStandardizer(name="VarianceStandardizer", neighbors=25)
#        valuation_calculator = ValuationCalculator(name="ValuationCalculator")

        try:
            settlements = settlement_calculator(expires, dividends=dividends)
            contracts = contract_downloader(symbol, settlements=settlements)
            options = option_downloader(contracts, dividends=dividends, interest=interest)
            options = sanity_filter(options)
            options = tenure_calculator(options)
            options = market_calculator(options)
            options = forward_calculator(options, dividends=dividends, interest=interest)
            options = moneyness_calculator(options)
            options = viability_filter(options)
            options = implied_calculator(options)
            options = greek_calculator(options)
            options = variance_calculator(options)

        except (Errors.Inlet.Missing, Errors.Inlet.Empty): return
        except (Errors.Outlet.Missing, Errors.Outlet.Empty): return

#        for partition in partition_calculator(options):
#            try:
#                screened = variance_screener(partition)
#                surface = surface_creator(screened, method="regression", smoothing=1/10, weights=None, extrapolate=True)
#                partition = variance_standardizer(partition, surface)
#                partition["tsv"] = surface(partition["tau"], partition["mae"])
#                partition = partition.where(partition["tsv"] >= 0).dropna(how="all", inplace=False)
#                partition["surfaced"] = np.sqrt(partition["tsv"] / partition["tau"])
#                partition = valuation_calculator(partition, carry=carry, volatility="surfaced", valuation="forecast")
#                # ...
#            except (Errors.Inlet.Missing, Errors.Inlet.Empty): continue
#            except (Errors.Outlet.Missing, Errors.Outlet.Empty): continue


if __name__ == "__main__":
    logging.basicConfig(level="INFO", format="[%(levelname)s, %(threadName)s]:  %(message)s", handlers=[logging.StreamHandler(sys.stdout)])
    warnings.filterwarnings("ignore")
    pd.set_option("display.max_columns", 50)
    pd.set_option("display.max_rows", 50)
    pd.set_option("display.width", 250)
    arguments, parameters = list(), dict()
    parameters["symbol"] = Querys.Symbol("ticker")
    parameters["today"] = Datetime.today().date()
    main(*arguments, **parameters)




