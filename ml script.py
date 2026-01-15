import mglearn
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import numpy as np
from sklearn.cluster import KMeans
from collections import Counter
from sklearn.linear_model import LinearRegression
from sklearn.model_selection import train_test_split, KFold, cross_val_score
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import f1_score, r2_score
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.svm import SVR, LinearSVR, SVC
from sklearn import preprocessing
from sympy import gamma

data = pd.read_csv("processed_large_dataset.csv", low_memory=False)
# Columns (23) have mixed types. Specify dtype option on import or set low_memory=False.
print(data)
print(data.info())

ro_ad = data[data['parameterWaterBodyCategory'] == 'GW']
ro_data = ro_ad.drop(["parameterSampleDepth", "procedureAnalyticalMethod", "resultObservationStatus", "Remarks", "metadata_statements",
                      "procedureLOQValue", "resultQualityObservedValueBelowLOQ"], axis=1)

print(len(ro_data))
print(ro_data.info())

ro_dataset = ro_data.drop(["metadata_statusCode", "metadata_beginLifeSpanVersion", "procedureAnalysedFraction", "procedureAnalysedMedia", "metadata_observationStatus"], axis=1)


print(ro_dataset.describe())
print(ro_dataset.shape)
print(ro_dataset.info())

from sklearn.preprocessing import LabelEncoder

categorical_cols = ro_dataset.select_dtypes(exclude=['number']).columns

le = LabelEncoder()

for col in categorical_cols:
    ro_dataset[col + "_encoded"] = le.fit_transform(ro_dataset[col])

print(ro_dataset.sample(10))

print(ro_dataset.info())


dataset = ro_dataset.drop(["monitoringSiteIdentifier", "monitoringSiteIdentifierScheme", "parameterWaterBodyCategory", "observedPropertyDeterminandCode", "resultUom", "phenomenonTimeSamplingDate", "metadata_versionId"], axis = 1)
print(dataset.info())

print(ro_dataset["phenomenonTimeSamplingDate"])
c = Counter(ro_dataset["phenomenonTimeSamplingDate"])
print(c)

s1 = pd.Series(ro_dataset["phenomenonTimeSamplingDate"])

s2 = s1.apply(pd.to_datetime).sort_values()
print(s2)

X = dataset.drop(["resultObservedValue"], axis = 1)
y = dataset["resultObservedValue"]
y = np.array(y).reshape(-1, 1)
print(y)

scaled_data = preprocessing.StandardScaler()
X_scaled=scaled_data.fit_transform(X)
y_scaled=scaled_data.fit_transform(y)

def scaled_data(X_scaled, y_scaled):
    X_scaled = X_scaled
    y_scaled = y_scaled
    print("X_train.scaled.mean is:{:.2f}".format(X_scaled.mean()))
    print("X_train.scaled.std is: {:.2f}".format(X_scaled.std()))
    print("y_train.scaled.mean is:{:.2f}".format(y_scaled.mean()))
    print("y_train.scaled.std is:{:.2f}".format(y_scaled.std()))

scaled_data(X_scaled, y_scaled.ravel())
print(X_scaled.shape)

X_train, X_test, y_train, y_test = train_test_split(X_scaled, y_scaled.ravel(), test_size=0.2, random_state=21, shuffle=True)


############

forest = RandomForestRegressor(n_estimators=100, random_state=5, max_depth=9, criterion="squared_error")
forest.fit(X_train, y_train)


print("Training score: {}".format(forest.score(X_train, y_train)))
print("Test set: {}".format(forest.score(X_test, y_test)))

kfold = KFold(n_splits=10)

scores = cross_val_score(forest, X_train, y_train, cv=kfold)
print("Mean of 10-fols cross validation: {}".format(scores.mean()))

best_score = 0
best_parameters = None

#for n_estimators in range(1, 200):
for max_depth in range(1, 11):
    for criterion in ['squared_error', 'absolute_error', 'friedman_mse']:
        forest = RandomForestRegressor(criterion=criterion, max_depth=max_depth, random_state=12)
        forest.fit(X_train, y_train)
        scores = forest.score(X_train, y_train)
        if scores > best_score:
            best_score = scores
            best_parameters = {'max_depth':max_depth, 'criterion':criterion}
print("Best score: {:.3f}".format(best_score))
print("Best params: {}".format(best_parameters))


