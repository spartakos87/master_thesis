# Literature review

[Abstract](../Abstract/README.md) · [Experiments](../Experiments/README.md) · [Algorithm for optimisation](../AlgorithmForOptimisation/README.md)

**When a shared IoT platform approaches saturation, which meters should change what they transmit, and for how long?** The application in this review is forecasting the next household power peak. A sender can delay a report without losing a single sample. It can also deliver a recent summary that hides a short peak. The distinction drives both the selection of studies and the comparisons below.

## Scope and selection

This targeted narrative review covers **70 distinct publications from 2017 through 27 December 2026**. It prioritises Elsevier publications (47) and Nature Portfolio (12, across *Scientific Reports*, *Scientific Data* and *Nature Communications*). Eleven additional papers supply close alternatives or foundations. The selection includes research articles, reviews, dataset descriptions and four conference papers (A05, C09, C12 and F04). B13 is a published IEEE Early Access article.

Searches combined terms such as `smart meter reporting intervals`, `IoT data reduction`, `feedback control cloud overload`, `age of information energy forecasting`, `task-oriented compression`, `peak load temporal resolution`, `stream processing resource prediction` and `multiple-choice multidimensional knapsack`. We followed publisher records, bibliographic indexes and proceedings to the published DOI. We kept work that informs at least one decision, outcome, baseline or data-quality check. We excluded preprints, repository manuscripts, journal pre-proofs and duplicate versions. The publication year follows the cited article or proceedings, which can differ from the year embedded in a DOI.

The notes draw on published abstracts and publicly available methods and results. Full-text coverage varies. This is a focused selection without a systematic-review completeness claim or pooled effect estimate. Each title links to the publication. The design implications refer to the proposed study.

| Area | Papers | Question for this study |
|---|---:|---|
| [A. Source reporting](#source-reporting) | 12 | Can the sender reduce work without changing the sampling clock? |
| [B. Freshness](#freshness) | 14 | Which meters should receive priority, and where should age be measured? |
| [C. Representation](#representation) | 13 | What information must survive compression? |
| [D. Forecast targets](#forecast-targets) | 11 | Is there evidence for predicting peaks at the proposed resolution? |
| [E. Measurements](#measurements) | 5 | Which traces and hardware support each claim? |
| [F. Optimisation](#optimisation) | 15 | How can a controller allocate scarce capacity in time? |

[Jump to the synthesis](#synthesis) · [Closest comparisons](#closest-comparisons) · [Proposed novelty](#proposed-novelty)

## Source reporting

Three decisions often appear together in this literature. A device can sample less often, transmit fewer messages, or send fewer values per message. Our design changes the last two. The first would change the reference trace against which we score each policy.

<a name="a01"></a>**A01 · Martins Dias et al. (2017).** [The impact of dual prediction schemes on the reduction of the number of transmissions in sensor networks](https://doi.org/10.1016/j.comcom.2017.08.002). *Computer Communications*.

The authors model how prediction and aggregation change message counts as reporting intervals, radio range and cross-sensor correlation vary. Savings depend on the source population and network layout. Report traffic per active meter alongside the fleet total.

<a name="a02"></a>**A02 · Bou Tayeh et al. (2018).** [A distributed real-time data prediction and adaptive sensing approach for wireless sensor networks](https://doi.org/10.1016/j.pmcj.2018.06.007). *Pervasive and Mobile Computing*.

The method combines changes to sensing frequency with prediction at both ends of a link. These actions save different costs. Fixing acquisition at 1 Hz lets the present study isolate the effects of transmission and encoding.

<a name="a03"></a>**A03 · Mohamed et al. (2018).** [Data reduction in a cloud-based AMI framework with service-replication](https://doi.org/10.1016/j.compeleceng.2018.02.042). *Computers & Electrical Engineering*.

A cloud-based metering service approximates readings using a pool of forecasting methods and replicates the service. This is an early example of using predictability to save traffic. It also exposes a separate cost, the computation required at the receiver.

<a name="a04"></a>**A04 · Mohamed et al. (2019).** [An adaptive framework for real-time data reduction in AMI](https://doi.org/10.1016/j.jksuci.2018.02.012). *Journal of King Saud University – Computer and Information Sciences*.

A supervised selector switches among forecasters as consumption patterns change. Its target is the reading that would otherwise travel over the network. Our primary target lies in a later 15-minute interval.

<a name="a05"></a>**A05 · Gotin et al. (2019).** [Overload Protection of Cloud-IoT Applications by Feedback Control of Smart Devices](https://doi.org/10.1145/3297663.3309673). *ACM/SPEC ICPE*.

The controller uses the cloud application's processing rate to adjust device send rates during overload. This is the closest reactive system baseline for E16. It motivates measuring how quickly the application recovers after a capacity drop.

<a name="a06"></a>**A06 · Suryavansh et al. (2021).** [A data-driven approach to increasing the lifetime of IoT sensor nodes](https://doi.org/10.1038/s41598-021-01431-y). *Scientific Reports*.

Ambrosia predicts a sensor stream over a moving window and uses a configurable error tolerance to decide when to transmit. The livestock-monitoring case shows why the tolerance must be checked against the application that consumes the readings.

<a name="a07"></a>**A07 · Fathalla et al. (2022).** [An LSTM-based distributed scheme for data transmission reduction of IoT systems](https://doi.org/10.1016/j.neucom.2021.02.105). *Neurocomputing*.

LSTM-DPS distributes a learned predictor across sending and receiving nodes to reduce reports. A predictor that suppresses accurate estimates introduces inference work and model state at the endpoints. Include those costs in a comparison with batching.

<a name="a08"></a>**A08 · Liazid et al. (2023).** [Data transmission reduction using prediction and aggregation techniques in IoT-based wireless sensor networks](https://doi.org/10.1016/j.jnca.2022.103556). *Journal of Network and Computer Applications*.

The authors combine an extended adaptive dual-prediction scheme with aggregation of temporally correlated readings. This motivates separating the savings from fewer message envelopes from savings due to fewer transmitted values.

<a name="a09"></a>**A09 · Płaczek (2024).** [Prediction-based data reduction with dynamic target node selection in IoT sensor networks](https://doi.org/10.1016/j.future.2023.11.007). *Future Generation Computer Systems*.

The method chooses which nodes should report for a monitoring task and uses prediction to reduce transmissions. Selection is already a contribution in the literature. E13 therefore tests the value of the proposed ranking against a matched random allocation.

<a name="a10"></a>**A10 · Chaudhary & Peddoju (2024).** [ADA²-IoT: An adaptive data aggregation algorithm for IoT infrastructure](https://doi.org/10.1016/j.iot.2024.101299). *Internet of Things*.

ADA²-IoT adapts aggregation to reduce redundant data and exchanges. The authors report both simulation and hardware experiments. The relevant extension here is to test how those savings affect a later forecast when a shared receiver saturates.

<a name="a11"></a>**A11 · Karadaş & Usanmaz (2026).** [Anomaly-based data reduction for energy-efficient edge computing in IoT with LoRa](https://doi.org/10.1038/s41598-026-48086-1). *Scientific Reports*.

Edge anomaly detectors, including DBSCAN and Isolation Forest, decide which observations deserve transmission over LoRa. An unusual observation may be precisely the one needed for peak prediction, so report errors separately during rapid load changes.

<a name="a12"></a>**A12 · Thiruchelvam et al. (2026).** [Lightweight energy efficient source-level adaptive computing framework for sustainable event-driven data transmission](https://doi.org/10.1038/s41598-026-74239-3). *Scientific Reports*.

The activity-driven transmission rule uses moving estimates of mean and dispersion to recognise important changes with low device overhead. Such a signal-only policy is a useful comparator when the bottleneck lies at the receiver.

## Freshness

Age of Information (AoI) is the time elapsed since the generation of the freshest usable update at a specified observer. A policy can reduce mean age while repeatedly disadvantaging one meter. For a forecast, the age of the latest observation and the completeness of the input window both matter.

<a name="b01"></a>**B01 · Kemal et al. (2020).** [On the trade-off between timeliness and accuracy for low voltage distribution system grid monitoring utilizing smart meter data](https://doi.org/10.1016/j.ijepes.2020.106090). *International Journal of Electrical Power & Energy Systems*.

The authors schedule a subset of meters during idle periods of a legacy collection cycle for low-voltage state estimation. More meters can improve observability while delaying the resulting estimate. This is a direct precedent for measuring quality and timeliness together.

<a name="b02"></a>**B02 · Yates et al. (2021).** [Age of Information: An Introduction and Survey](https://doi.org/10.1109/JSAC.2021.3065072). *IEEE Journal on Selected Areas in Communications*.

This survey develops age metrics from generation and receipt times across queues and networks. It explains why generating updates faster can increase waiting time. The observation point and the time weighting of age measurements must therefore be explicit.

<a name="b03"></a>**B03 · Yazdani & Lucani Rötter (2021).** [Online Compression of Multiple IoT Sources Reduces the Age of Information](https://doi.org/10.1109/JIOT.2021.3064511). *IEEE Internet of Things Journal*.

Lossless online deduplication exploits redundancy across sources and considers when the receiver can decode an update. A recently arrived packet can still be unusable. Measure freshness at the bridge and at inference separately.

<a name="b04"></a>**B04 · Hribar et al. (2022).** [Timely and sustainable: Utilising correlation in status updates of battery-powered and energy-harvesting sensors using Deep Reinforcement Learning](https://doi.org/10.1016/j.comcom.2022.05.030). *Computer Communications*.

A gateway learns individual reporting intervals from correlation, age and available sensor energy. A common fixed interval is a weak comparator for a selective controller. A stronger test holds the resource budget and the eligible population constant.

<a name="b05"></a>**B05 · Abbas et al. (2023).** [A comprehensive survey on age of information in massive IoT networks](https://doi.org/10.1016/j.comcom.2022.10.018). *Computer Communications*.

This survey connects queueing models to device access, scheduling and implementation choices at massive scale. Its treatment of shared access motivates reporting the distribution of age across devices as well as an overall average.

<a name="b06"></a>**B06 · Mena & Núñez (2023).** [Age of information in IoT-based networked control systems: A MAC perspective](https://doi.org/10.1016/j.automatica.2022.110652). *Automatica*.

The authors derive age behaviour for independent control loops sharing a wireless medium under contention-based and scheduled access. Identical source periods can produce different arrival patterns. Log actual receipt times.

<a name="b07"></a>**B07 · Zhang et al. (2023).** [Information freshness optimization of multiple status update streams in Internet of things: Generation rate control and service rate reservation](https://doi.org/10.1016/j.dcan.2022.05.001). *Digital Communications and Networks*.

A multi-stream queueing model studies generation-rate control and service-rate reservation through weighted average age. The first lever corresponds to meter reporting. Keeping service capacity fixed gives a cleaner test of its value.

<a name="b08"></a>**B08 · Akar & Karasan (2023).** [Is proportional fair scheduling suitable for age-sensitive traffic?](https://doi.org/10.1016/j.comnet.2023.109668). *Computer Networks*.

The paper studies whether proportional fairness in throughput also protects age-sensitive traffic and identifies regimes with weak peak-age performance. A fleet total can hide repeatedly delayed meters.

<a name="b09"></a>**B09 · Hegde et al. (2024).** [Age of information for remote sensing with uncoordinated finite-horizon access](https://doi.org/10.1016/j.icte.2024.03.001). *ICT Express*.

Uncoordinated sensors share a finite access horizon and can collide. The analysis motivates varying start phases and explicitly testing bursts. The radio collision model does not directly describe a wired MQTT experiment.

<a name="b10"></a>**B10 · Noroozi & Fidler (2024).** [Age- and deviation-of-information of hybrid time- and event-triggered systems: What matters more, determinism or resource conservation?](https://doi.org/10.1016/j.peva.2024.102412). *Performance Evaluation*.

The authors derive probabilistic bounds on both information age and deviation for periodic, event-triggered and hybrid updates. Event-triggered reporting can preserve signal agreement at lower utilisation. Freshness and fidelity need separate measurements.

<a name="b11"></a>**B11 · Farooq et al. (2025).** [Prioritization of smart meters based on data monitoring for enhanced grid resilience](https://doi.org/10.1016/j.comcom.2025.108082). *Computer Communications*.

The authors estimate the chance that monitored data disagree with the underlying state, then use an assignment algorithm to prioritise meter reads. They evaluate the policy on Danish grid data. This is a useful precedent for estimating a meter-specific cost of delay.

<a name="b12"></a>**B12 · Hribar et al. (2025).** [The role of age of information in enhancing short-term energy forecasting](https://doi.org/10.1016/j.energy.2025.134704). *Energy*.

The study changes processing priority at a smart-meter aggregation node and evaluates five energy forecasters on real electricity data in simulation. It directly links age-aware processing to forecast error. Our control acts earlier, before transmission.

<a name="b13"></a>**B13 · Zhang & Lin (2026).** [Optimal Scheduling of Smart Meter Measurement Reporting Intervals for Distribution System Monitoring and State Estimation](https://doi.org/10.1109/TSG.2026.3753578). *IEEE Transactions on Smart Grid, Early Access*.

The authors optimise each meter's reporting interval using time-skew error under a fixed communication budget. They also allow event-triggered updates and reassess the schedule after distribution shifts. The target is network state estimation, which differs from future household peaks.

<a name="b14"></a>**B14 · Ghasemi & Hashemi (2026).** [Enhancing Time-Series Forecasting With Age of Information and Data Relevance in Task-Oriented, Energy-Efficient Wireless Communication](https://doi.org/10.1109/TGCN.2026.3684517). *IEEE Transactions on Green Communications and Networking*.

The authors jointly control information age and the dimension of a compressed representation for forecasting over a wireless channel. They evaluate solar generation and traffic data. This directly challenges any claim that combining compression, freshness and forecasting is sufficient novelty.

## Representation

A byte saved by batching removes an envelope. A byte saved by discarding frequency components can change what the forecaster sees. The strongest comparison for a fixed forecasting model is a compact representation that preserves every input feature exactly.

<a name="c01"></a>**C01 · Das et al. (2020).** [NeuralCompression: A machine learning approach to compress high frequency measurements in smart grid](https://doi.org/10.1016/j.apenergy.2019.113966). *Applied Energy*.

NeuralCompression uses an autoencoder to encode high-frequency grid measurements at the source and examines transfer across datasets. A learned representation warrants evaluation on unseen load patterns and on the actual encoding device.

<a name="c02"></a>**C02 · Wang et al. (2020).** [A novel smart meter data compression method via stacked convolutional sparse auto-encoder](https://doi.org/10.1016/j.ijepes.2019.105761). *International Journal of Electrical Power & Energy Systems*.

Stacked sparse convolutional autoencoders compress smart-meter series while seeking smaller models and lower reconstruction error. The paper illustrates why reconstruction quality is a useful diagnostic. A forecast still requires independent scoring.

<a name="c03"></a>**C03 · Mendes et al. (2020).** [An adaptive data compression mechanism for smart meters considering a demand side management scenario](https://doi.org/10.1016/j.jclepro.2020.120190). *Journal of Cleaner Production*.

The meter adjusts compression for demand-side management to reduce communications with the utility. This moves the decision close to the data source. It motivates measuring edge computation as well as central processing.

<a name="c04"></a>**C04 · Liu et al. (2020).** [Super Resolution Perception for Smart Meter Data](https://doi.org/10.1016/j.ins.2020.03.088). *Information Sciences*.

The paper formulates recovery of fine-grained load profiles from lower-resolution meter readings as a super-resolution problem. Such estimates depend on assumptions about the signal. They cannot establish the true maximum inside a recorded energy interval.

<a name="c05"></a>**C05 · Lee et al. (2021).** [Frequency Selective Auto-Encoder for Smart Meter Data Compression](https://doi.org/10.3390/s21041521). *Sensors*.

The method selects encoders and decoders according to frequency characteristics to improve reconstruction under fluctuations. The useful comparison for Fourier reporting is whether retaining additional frequency content improves the subsequent peak forecast.

<a name="c06"></a>**C06 · Liu et al. (2023).** [A divide-and-conquer method for compression and reconstruction of smart meter data](https://doi.org/10.1016/j.apenergy.2023.120851). *Applied Energy*.

The authors segment demand by fluctuation pattern and apply different compression methods, including cloud-assisted updates to a compressed-sensing model. The same byte budget may be worth allocating differently to quiet and rapidly changing meters.

<a name="c07"></a>**C07 · Lin et al. (2024).** [Cocv: A compression algorithm for time-series data with continuous constant values in IoT-based monitoring systems](https://doi.org/10.1016/j.iot.2023.101049). *Internet of Things*.

Cocv removes redundant points in constant runs and provides online and offline variants. This suggests a simple lossless control for flat periods, where an elaborate transform may offer little extra benefit.

<a name="c08"></a>**C08 · Yuan et al. (2024).** [Unleashing the benefits of smart grids by overcoming the challenges associated with low-resolution data](https://doi.org/10.1016/j.xcrp.2024.101830). *Cell Reports Physical Science*.

The authors examine the limitations of low-resolution utility data and outline a dictionary-based architecture for retaining high-resolution records across users and the data centre. The distinction between what is sensed, stored and transmitted matters for reproducibility.

<a name="c09"></a>**C09 · Muñiz-Cuza et al. (2024).** [Evaluating the Impact of Error-Bounded Lossy Compression on Time Series Forecasting](https://doi.org/10.48786/edbt.2024.56). *EDBT*.

The experiment crosses seven forecasters, three error-bounded compressors and six datasets. It connects forecast sensitivity to properties of the underlying series, including distribution shifts between windows. A single reconstruction tolerance cannot substitute for a forecasting experiment.

<a name="c10"></a>**C10 · Fernández de Barrena et al. (2025).** [Adaptive high frequency data streaming for Soft Real-Time Industrial AI: A scalable microservices based architecture with dynamic downsampling](https://doi.org/10.1016/j.array.2025.100488). *Array*.

An edge server changes the sampling density of transmitted industrial signals. A fog service upsamples, extracts features, performs inference and analyses network latency. E9 and E11 similarly isolate the cost of rebuilding a signal before inference.

<a name="c11"></a>**C11 · Seo et al. (2026).** [Event-preserving autoencoder for compression of transient-rich load profiles in smart metering systems](https://doi.org/10.1016/j.ijepes.2026.111793). *International Journal of Electrical Power & Energy Systems*.

The event-preserving autoencoder is designed for loads with transients and uses shift-equivariant representations. Its focus on short events motivates scoring both maximum reconstruction error and future-peak forecast error, which can move independently.

<a name="c12"></a>**C12 · Muñiz-Cuza et al. (2026).** [CAMEO: Autocorrelation-Preserving Line Simplification for Lossy Time Series Compression](https://doi.org/10.48786/edbt.2026.02). *EDBT*.

CAMEO simplifies time series while preserving autocorrelation. Its experiments include downstream forecasting. It suggests that choosing which property to preserve can matter more than minimising a pointwise distortion score.

<a name="c13"></a>**C13 · Li et al. (2026).** [Adaptive Data Compression Algorithm of Consumption Data Based on Cloud-Edge Collaboration and Q-Learning](https://doi.org/10.3390/app16189027). *Applied Sciences*.

A cloud model forecasts electricity demand and a Q-learning policy issues compression instructions to terminals using lossless algorithms. This is a close precedent for adaptive encoding. Here the resource predictor estimates platform pressure, while a separate forecaster predicts electricity demand.

## Forecast targets

A household can consume the same number of watt-hours in two intervals with very different maximum power. That mathematical fact justifies a separate peak label. Whether high-frequency history helps to predict that label remains an empirical question.

<a name="d01"></a>**D01 · Lusis et al. (2017).** [Short-term residential load forecasting: Impact of calendar effects and forecast granularity](https://doi.org/10.1016/j.apenergy.2017.07.114). *Applied Energy*.

The authors vary temporal granularity and calendar inputs in forecasts for 27 Australian households. Their comparisons show how conclusions about model quality depend on the resolution of the target. Hold the target fixed when changing the reporting cadence.

<a name="d02"></a>**D02 · Bessani et al. (2020).** [Multiple households very short-term load forecasting using bayesian networks](https://doi.org/10.1016/j.epsr.2020.106733). *Electric Power Systems Research*.

Bayesian networks use past demand alongside information about households, usage and weather to predict the next interval. For real-time comparisons, every policy must have access to the same covariates at prediction time.

<a name="d03"></a>**D03 · Kobylinski et al. (2020).** [High-resolution net load forecasting for micro-neighbourhoods with high penetration of renewable energy sources](https://doi.org/10.1016/j.ijepes.2019.105635). *International Journal of Electrical Power & Energy Systems*.

The study forecasts quarter-hourly net demand for small groups of households with substantial photovoltaic generation. Aggregation across homes changes the signal seen by the predictor. Household peaks need a separate evaluation before aggregation.

<a name="d04"></a>**D04 · Haben et al. (2021).** [Review of low voltage load forecasting: Methods, applications, and recommendations](https://doi.org/10.1016/j.apenergy.2021.117798). *Applied Energy*.

The review connects low-voltage forecasting methods to applications, available data and levels of aggregation. It makes the case for evaluating forecasts at the scale where decisions will be taken. Report distributions of errors by meter as well as a pooled value.

<a name="d05"></a>**D05 · Gilbert et al. (2023).** [Probabilistic load forecasting for the low voltage network: Forecast fusion and daily peaks](https://doi.org/10.1016/j.segan.2023.100998). *Sustainable Energy, Grids and Networks*.

The authors estimate the timing and size of daily peaks and combine that information with probabilistic load curves. Explicitly forecasting an extreme can serve a different decision from predicting the average curve. Our experiment tests a much shorter horizon.

<a name="d06"></a>**D06 · Muqtadir et al. (2025).** [Nowcasting the next hour of residential load using boosting ensemble machines](https://doi.org/10.1038/s41598-025-91767-6). *Scientific Reports*.

The authors use boosting ensembles for next-hour residential load prediction across 13 sites in North America and Europe. This provides a reason to retain an hourly energy forecast as a comparison task with different information requirements.

<a name="d07"></a>**D07 · Sandmeier et al. (2025).** [Detecting residential power peaks for innovative tariff designs: A living lab experiment](https://doi.org/10.1016/j.enbuild.2025.115350). *Energy and Buildings*.

A living lab examines whether residential power peaks can inform tariff design. Reporting both the interval average and the maximum exposes two distinct quantities for the same interval. The study motivates keeping peak and energy labels separate.

<a name="d08"></a>**D08 · Kamana-Williams et al. (2026).** [Are we underestimating peak loads? Effects of temporal resolution, demand aggregation, and household characteristics in energy models](https://doi.org/10.1016/j.tej.2026.107568). *The Electricity Journal*.

A validated agent-based model produces minute-level household loads in New Zealand. The authors examine how temporal resolution, household characteristics and aggregation alter peak estimates. Their simulated profiles illustrate a measurement issue. A measured one-second trace is needed to validate a one-second target.

<a name="d09"></a>**D09 · Lee (2026).** [Optimizing smart meter data acquisition for residential load forecasting: Minimum requirements for interval, precision, and historical duration](https://doi.org/10.1016/j.segan.2026.102284). *Sustainable Energy, Grids and Networks*.

Across 3,000 households and eight models, the study varies reading interval, numerical precision and history length. It finds practical trade-offs at 15–30 minutes for the tasks considered. This is a strong reason to test whether fine resolution actually buys forecast accuracy here.

<a name="d10"></a>**D10 · Nathan & Pathmanaban (2026).** [Peak-aware short-term household electricity consumption forecasting using deep learning and transformer-based architectures](https://doi.org/10.1038/s41598-026-71915-2). *Scientific Reports*.

The authors compare recurrent and Transformer-based approaches with attention to consumption peaks. Their analysis resamples minute-level household readings to hourly values. A model that handles hourly extremes well still needs testing against shorter transients.

<a name="d11"></a>**D11 · Dube et al. (2026).** [A survey and benchmark for household electricity forecasting: From statistical to foundation models](https://doi.org/10.1016/j.egyr.2026.109594). *Energy Reports*.

The benchmark compares 30 models, including statistical methods, machine learning and zero-shot foundation models, on household consumption, solar generation and battery use. Changing predictors between policies could easily obscure a reporting effect. Freeze the forecasting recipe for the primary test.

## Measurements

External datasets can add variation in households, tariffs and devices. A change of measurement unit or sampling rate also changes the prediction problem. The following studies help choose independent validation data and specify which comparisons are valid.

<a name="e01"></a>**E01 · Wenninger et al. (2021).** [DEDDIAG, a domestic electricity demand dataset of individual appliances in Germany](https://doi.org/10.1038/s41597-021-00963-2). *Scientific Data*.

DEDDIAG includes German appliance measurements at 1 Hz with annotated events. It provides short switching transients for testing representation error. An appliance event is a different label from a whole-home peak.

<a name="e02"></a>**E02 · Pullinger et al. (2021).** [The IDEAL household energy dataset, electricity, gas, contextual sensor data and survey data for 255 UK homes](https://doi.org/10.1038/s41597-021-00921-y). *Scientific Data*.

IDEAL covers 255 UK homes and includes high-frequency household electricity channels with contextual data. It is a candidate for testing generalisation across homes. Check which channels represent active power in W, which represent apparent power in VA, and where observations are missing.

<a name="e03"></a>**E03 · Schlemminger et al. (2022).** [Dataset on electrical single-family house and heat pump load profiles in Germany](https://doi.org/10.1038/s41597-022-01156-1). *Scientific Data*.

The dataset covers household and heat-pump loads in 38 German homes with ten-second measurements and multiple electrical quantities. It supports tests of heterogeneous load patterns at its native resolution. A ten-second series cannot certify a one-second maximum.

<a name="e04"></a>**E04 · Athanasoulias et al. (2024).** [The Plegma dataset: Domestic appliance-level and aggregate electricity demand with metadata from Greece](https://doi.org/10.1038/s41597-024-03208-0). *Scientific Data*.

Plegma pairs aggregate and appliance data with metadata for 13 Greek households over a year. Its ten-second readings offer a geographically relevant secondary test with a separately defined ten-second target. Keep the results separate from the 1 Hz evaluation.

<a name="e05"></a>**E05 · Li et al. (2024).** [Introducing edge intelligence to smart meters via federated split learning](https://doi.org/10.1038/s41467-024-53352-9). *Nature Communications*.

The authors split a federated load-prediction model between meters and a server and study the constraints of the meter hardware. Moving work to the edge has measurable costs. Record encoder time, memory and any additional state on the gateway.

## Optimisation

The allocation problem has one mutually exclusive choice per meter and several common limits. The first two papers inform the solver. The others show how much of the surrounding control problem already exists in edge and stream-processing research.

<a name="f01"></a>**F01 · Caserta & Voß (2019).** [The robust multiple-choice multidimensional knapsack problem](https://doi.org/10.1016/j.omega.2018.06.014). *Omega*.

The authors formulate a multiple-choice knapsack problem with several resource constraints and uncertain inputs. Their analysis motivates testing how conservative capacity estimates change a feasible allocation. A margin learned from observed residuals needs independent calibration.

<a name="f02"></a>**F02 · Lamanna et al. (2022).** [A two-phase kernel search variant for the multidimensional multiple-choice knapsack problem](https://doi.org/10.1016/j.ejor.2021.05.007). *European Journal of Operational Research*.

The method restricts the search to promising variable sets and solves a sequence of smaller mixed-integer problems. For a controller with a short decision interval, compare a bounded heuristic with exact small instances and report the gap alongside runtime.

<a name="f03"></a>**F03 · Shi et al. (2022).** [Joint Online Optimization of Data Sampling Rate and Preprocessing Mode for Edge–Cloud Collaboration-Enabled Industrial IoT](https://doi.org/10.1109/JIOT.2022.3150386). *IEEE Internet of Things Journal*.

The authors optimise acquisition rates and preprocessing jointly with communication and computing decisions under accuracy and delay requirements. They use online optimisation to manage energy. Fixing acquisition here preserves the same underlying readings for every policy.

<a name="f04"></a>**F04 · Laso et al. (2025).** [A Multidimensional Elasticity Framework for Adaptive Data Analytics Management in the Computing Continuum](https://doi.org/10.1109/ICC52391.2025.11161512). *IEEE ICC*.

The elasticity framework uses Q-learning to choose collection frequency, the share of active sources and resource capacity. Its simulations motivate a stronger comparator than a fixed period. Our study measures elapsed age at the receiver and keeps capacity fixed throughout each normal run.

<a name="f05"></a>**F05 · Azar et al. (2019).** [An energy efficient IoT data compression approach for edge machine learning](https://doi.org/10.1016/j.future.2019.02.005). *Future Generation Computer Systems*.

The authors compress wearable sensor streams under an error tolerance and evaluate learning from reconstructed values. They connect compression to edge computing and application quality. A meter experiment should likewise charge the encoder and score the final task.

<a name="f06"></a>**F06 · Qin et al. (2019).** [Enactment of adaptation in data stream processing with latency implications—A systematic literature review](https://doi.org/10.1016/j.infsof.2019.03.006). *Information and Software Technology*.

This systematic review analyses the latency incurred when a stream processor enacts an adaptation. A controller can choose the right action too late. Measure decision time, command propagation and the time until a changed payload appears separately.

<a name="f07"></a>**F07 · Zamani et al. (2020).** [An edge-aware autonomic runtime for data streaming and in-transit processing](https://doi.org/10.1016/j.future.2020.03.037). *Future Generation Computer Systems*.

The runtime adjusts data resolution and aggregation while data travel through a distributed system with changing resources. The work connects representation decisions to timely delivery. A meter-side controller adds a choice of which sources should incur the reduction.

<a name="f08"></a>**F08 · Serhani et al. (2020).** [Self-adapting cloud services orchestration for fulfilling intensive sensory data-driven IoT workflows](https://doi.org/10.1016/j.future.2020.02.066). *Future Generation Computer Systems*.

The service orchestration framework combines resource-use prediction with adaptation of intensive IoT workflows, including compression at the edge. This overlap limits claims based on architectural components alone. A stronger question asks which decision improves a measured forecast under a common budget.

<a name="f09"></a>**F09 · Huang et al. (2023).** [AoI-aware energy control and computation offloading for industrial IoT](https://doi.org/10.1016/j.future.2022.09.007). *Future Generation Computer Systems*.

The authors study age-aware energy management and computation offloading in industrial IoT using device and edge queues. Their formulation illustrates how computation affects age after network delivery. Include downstream waiting time in the experiment.

<a name="f10"></a>**F10 · Ntumba et al. (2024).** [Adaptive Scheduling of Continuous Operators for IoT Edge Analytics](https://doi.org/10.1016/j.future.2024.04.029). *Future Generation Computer Systems*.

The scheduler adapts the placement of continuous operators across edge, fog and cloud resources under response-time constraints. Fixing placement and operator parallelism isolates the effect of actions taken by the senders.

<a name="f11"></a>**F11 · Li et al. (2024).** [Online resolution adaptation and resource allocation for edge-assisted video analytics](https://doi.org/10.1016/j.comnet.2024.110342). *Computer Networks*.

Online video analytics jointly adapts resolution and resource allocation under variable communication conditions. The cost of higher fidelity includes both transfer and inference. Profile each meter representation on the same host before estimating its value per unit of capacity.

<a name="f12"></a>**F12 · Simaiya et al. (2024).** [A hybrid cloud load balancing and host utilization prediction method using deep learning and optimization techniques](https://doi.org/10.1038/s41598-024-51466-0). *Scientific Reports*.

The study uses host utilisation prediction and optimisation to balance cloud workload. It motivates measuring several resources when anticipating saturation. Validate the resource forecast against observed overload episodes separately from evaluating the resulting decisions.

<a name="f13"></a>**F13 · Cui et al. (2025).** [A task decomposition and scheduling model for power IoT data acquisition with overlapping data efficiency optimization](https://doi.org/10.1038/s41598-025-02882-3). *Scientific Reports*.

The authors decompose and schedule overlapping acquisition tasks in power IoT systems to avoid repeating work. The analogous engineering question here is whether several forecasts can reuse the same edge statistics without asking the meter for another payload.

<a name="f14"></a>**F14 · Pedratscher et al. (2025).** [STREAMLINE: Dynamic and Resource-Efficient Auto-Tuning of Stream Processing Data Pipeline Ensembles](https://doi.org/10.1016/j.iot.2025.101731). *Internet of Things*.

STREAMLINE uses prediction and automatic tuning to manage competing stream-processing pipelines. Its choices affect shared processing resources. In the proposed experiment the controller changes incoming work while the stream-processing configuration is held constant.

<a name="f15"></a>**F15 · Wladdimiro et al. (2026).** [A Multi-Model predictive framework for adaptive resource management in stream processing systems](https://doi.org/10.1016/j.future.2026.108461). *Future Generation Computer Systems*.

The authors compare and select forecasting models over several observation windows to manage resources in Apache Storm. Prediction error and operational benefit are separate outcomes. An accurate pressure forecast has value here only if the resulting commands improve delivery or reduce traffic.

## Synthesis

The studies support three conclusions for the experimental design.

1. **Start with lossless batching.** A01–A10 and C07 show several ways to reduce traffic. Sending thirty unchanged samples together can remove most message envelopes. A learned or spectral method earns its place only if it improves on that inexpensive control under the same age limit.
2. **Measure time at the application.** B02, B03, B10 and B12 connect update timing, decodability and downstream usefulness. Record successful arrival, incorporation into a forecast and database commit separately. A prompt message cannot rescue a forecast that sits in a processing queue.
3. **Test the value of detail before optimising it.** C09, C11, C12 and D05–D10 make reconstruction error, energy conservation and future peak error distinct endpoints. E12 tests whether the model needs any reconstructed waveform. D09 motivates trying coarse inputs even when a 1 Hz reference is available.

## Closest comparisons

The rows describe the part of each study most relevant to the proposed test. The last column identifies the additional comparison needed here.

| Prior study | Decision and evidence | What our experiment must isolate |
|---|---|---|
| [A05](#a05) Gotin et al. | Cloud throughput feeds back into device rates during overload. | Forecast the pressure, then compare with the same controller using current pressure alone. |
| [B04](#b04) Hribar et al. and [B11](#b11) Farooq et al. | Per-source intervals or priorities reflect age, correlation or mismatch risk. | Test whether ranking by likely forecast harm beats random selection at matched cost. |
| [B12](#b12) Hribar et al. | Processing priority affects energy forecasts at an aggregation node. | Move the decision upstream and time the path from acquisition to persistent forecast. |
| [B13](#b13) Zhang & Lin | Meter-specific periods manage time skew for state estimation within a communication budget. | Jointly choose period and content for a future peak under measured processing limits. |
| [B14](#b14) Ghasemi & Hashemi | Age and representation size jointly affect forecasting over a wireless link. | Test whether anticipating shared processing pressure helps across many senders at equal capacity. |
| [C09](#c09) Muñiz-Cuza et al. and [C13](#c13) Li et al. | Forecasting under compression and forecast-guided choice of compression are both established. | Distinguish a forecast of infrastructure demand from a forecast of electrical demand. |
| [C10](#c10) Fernández de Barrena et al. and [F08](#f08) Serhani et al. | Adaptive resolution, edge compression, resource prediction and downstream processing already appear in IoT architectures. | Measure the incremental value of the allocation rule over fixed, reactive and feature-preserving policies. |
| [F03](#f03) Shi et al. and [F04](#f04) Laso et al. | Joint decisions can span acquisition, preprocessing, active sources and computing resources. | Keep every meter sensing at 1 Hz and the operator parallelism fixed. Account for transition cost and fairness. |
| **Proposed study** | Choose a report period and payload for each meter before a predicted overload. Use delayed evidence of peak error. | Compare deadline misses, age violations, bytes and forecast loss on paired traces with identical host limits. |

## Proposed novelty

**The contribution to test is a per-meter allocation rule that anticipates pressure on a fixed receiver and spends a shared reporting budget where loss of detail is most likely to harm a timely peak forecast.** The rule prices a longer wait separately from a change of representation. It uses a 60-second infrastructure forecast, measured traffic and only those peak errors whose target intervals have already closed. Every meter continues sampling at 1 Hz. The objective and implementation plan are in [Algorithm for optimisation](../AlgorithmForOptimisation/README.md).

The decisive evidence would be fewer missing or late 15-minute peak forecasts at matched communication limits, with acceptable age and a predeclared bound on extra error in watts. The [experiment plan](../Experiments/README.md) separates prediction from reaction, informed selection from chance, and waveform transmission from exact feature delivery. If exact features match the raw model at lower cost, the case for Fourier transmission narrows to tasks that demonstrably need additional signal detail. If the reactive allocator performs equally well, the experiment provides no evidence for predictive control.

The reviewed work already covers selective reporting, adaptive compression, age-aware forecasting and resource prediction. Priority for their combination remains unproven. The proposed evidence concerns a specific control rule and the conditions under which it improves delivery.
