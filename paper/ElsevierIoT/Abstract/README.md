# Predictive and Freshness-Aware Adaptive Data Reporting for Large-Scale IoT Systems: A Smart Metering Case Study

[Literature review](../LiteratureReview/README.md) · [Experiments](../Experiments/README.md) · [Algorithm for optimisation](../AlgorithmForOptimisation/README.md)

## Abstract

A shared IoT platform can miss the deadline for a household power forecast even when every meter reports once per second. Batching reduces message traffic but delays observations, while compression can hide short changes in demand. We propose a controller that anticipates processing overload and decides which smart meters should change their reporting interval and which information each report should retain. Meters continue measuring active power at 1 Hz. Every five seconds, the controller combines a 60-second forecast of platform pressure with incoming traffic, per-meter Age of Information, signal variability and errors from previously scored forecasts. It allocates message, byte and processing budgets across full samples, compact statistics and selected Fourier coefficients. Every ten minutes, the application predicts the highest one-second power reading in the following 15 minutes. We will compare predictive and reactive control under identical computing limits, including a baseline that transmits the exact features required by the forecaster. Recorded household power will support accuracy evaluation. Staggered replay from a separate machine will test scalability and recovery from overload. The primary question is whether anticipation reduces late or missing forecasts at comparable traffic levels while keeping data age and additional peak prediction error within predefined limits.

**Keywords** — smart metering, adaptive reporting, Age of Information, resource forecasting, edge compression, peak load forecasting

*Study status — Proposed manuscript for Elsevier’s Internet of Things. The evaluation is pending. The submission abstract should include measured effects, uncertainty and the tested operating range once the experiments are complete.*
