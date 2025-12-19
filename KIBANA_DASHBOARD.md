# Guide de Configuration du Dashboard Kibana

Ce guide vous accompagne étape par étape pour créer un dashboard complet dans Kibana pour visualiser vos données ClickStream.

## 📋 Prérequis

1. Tous les services sont démarrés (`docker-compose up -d`)
2. Le producer génère des données
3. Spark Streaming envoie les données à Elasticsearch
4. Vous avez accès à Kibana : http://localhost:5601

## 🎯 Étape 1 : Créer l'Index Pattern

1. **Ouvrez Kibana** : http://localhost:5601

2. **Accédez à Stack Management** :
   - Cliquez sur le menu hamburger (☰) en haut à gauche
   - Allez dans **Stack Management** → **Index Patterns**

3. **Créez un nouvel Index Pattern** :
   - Cliquez sur **Create index pattern**
   - Dans **Index pattern name**, entrez : `clickstream-events*`
   - Cliquez sur **Next step**

4. **Sélectionnez le champ de temps** :
   - Dans **Time field**, sélectionnez `timestamp`
   - Cliquez sur **Create index pattern**

✅ Votre index pattern est maintenant créé !

## 📊 Étape 2 : Créer les Visualisations

### Visualisation 1 : Timeline des Événements (Line Chart)

1. **Créez une nouvelle visualisation** :
   - Menu → **Analytics** → **Visualize Library**
   - Cliquez sur **Create visualization**
   - Sélectionnez **Line**

2. **Sélectionnez l'index** :
   - Choisissez `clickstream-events*`

3. **Configurez l'axe X** :
   - **Aggregation** : Date Histogram
   - **Field** : `timestamp`
   - **Interval** : Auto ou 1 minute

4. **Configurez l'axe Y** :
   - **Aggregation** : Count

5. **Sauvegardez** :
   - Cliquez sur **Save** en haut
   - Nom : "Timeline des Événements"

### Visualisation 2 : Événements par Action (Pie Chart)

1. **Créez une nouvelle visualisation** :
   - **Create visualization** → **Pie**

2. **Sélectionnez l'index** : `clickstream-events*`

3. **Configurez les segments** :
   - **Slice by** : Terms
   - **Field** : `action.keyword`
   - **Size** : 10

4. **Métrique** :
   - **Aggregation** : Count

5. **Sauvegardez** : "Événements par Action"

### Visualisation 3 : Événements par Pays (Vertical Bar)

1. **Créez une nouvelle visualisation** :
   - **Create visualization** → **Vertical Bar**

2. **Sélectionnez l'index** : `clickstream-events*`

3. **Axe X** :
   - **Aggregation** : Terms
   - **Field** : `country.keyword`
   - **Size** : 10
   - **Order by** : Metric: Count

4. **Axe Y** :
   - **Aggregation** : Count

5. **Sauvegardez** : "Événements par Pays"

### Visualisation 4 : Événements par Device (Pie Chart)

1. **Créez une nouvelle visualisation** :
   - **Create visualization** → **Pie**

2. **Sélectionnez l'index** : `clickstream-events*`

3. **Configurez les segments** :
   - **Slice by** : Terms
   - **Field** : `device.keyword`

4. **Métrique** :
   - **Aggregation** : Count

5. **Sauvegardez** : "Événements par Device"

### Visualisation 5 : Pages les plus visitées (Data Table)

1. **Créez une nouvelle visualisation** :
   - **Create visualization** → **Data Table**

2. **Sélectionnez l'index** : `clickstream-events*`

3. **Configurez les lignes** :
   - **Rows** : Terms
   - **Field** : `page.keyword`
   - **Size** : 10
   - **Order by** : Metric: Count (Descending)

4. **Métrique** :
   - **Aggregation** : Count

5. **Sauvegardez** : "Pages les plus visitées"

### Visualisation 6 : Revenus par Pays (Horizontal Bar)

1. **Créez une nouvelle visualisation** :
   - **Create visualization** → **Horizontal Bar**

2. **Sélectionnez l'index** : `clickstream-events*`

3. **Ajoutez un filtre** :
   - Cliquez sur **Add a filter**
   - **Field** : `action.keyword`
   - **Operator** : is
   - **Value** : `purchase`
   - Cliquez sur **Save**

4. **Axe Y** :
   - **Aggregation** : Terms
   - **Field** : `country.keyword`
   - **Size** : 10

5. **Axe X** :
   - **Aggregation** : Sum
   - **Field** : `revenue`

6. **Sauvegardez** : "Revenus par Pays"

### Visualisation 7 : Sessions Actives (Metric)

1. **Créez une nouvelle visualisation** :
   - **Create visualization** → **Metric**

2. **Sélectionnez l'index** : `clickstream-events*`

3. **Configurez la métrique** :
   - **Aggregation** : Unique Count
   - **Field** : `session_id.keyword`

4. **Sauvegardez** : "Sessions Actives"

### Visualisation 8 : Top Produits Achetés (Data Table)

1. **Créez une nouvelle visualisation** :
   - **Create visualization** → **Data Table**

2. **Sélectionnez l'index** : `clickstream-events*`

3. **Ajoutez un filtre** :
   - **Field** : `action.keyword`
   - **Operator** : is
   - **Value** : `purchase`

4. **Configurez les lignes** :
   - **Rows** : Terms
   - **Field** : `product_id.keyword`
   - **Size** : 10
   - **Order by** : Metric: Count (Descending)

5. **Métrique** :
   - **Aggregation** : Count

6. **Sauvegardez** : "Top Produits Achetés"

### Visualisation 9 : Taux de Conversion (Metric)

1. **Créez une nouvelle visualisation** :
   - **Create visualization** → **Metric**

2. **Sélectionnez l'index** : `clickstream-events*`

3. **Configurez la métrique** :
   - **Aggregation** : Ratio
   - **Numerator** : 
     - **Aggregation** : Count
     - **Filter** : `action.keyword = purchase`
   - **Denominator** :
     - **Aggregation** : Count
     - **Filter** : `action.keyword = page_view`
   - **Format** : Percent (0.00%)

4. **Sauvegardez** : "Taux de Conversion"

## 🎨 Étape 3 : Créer le Dashboard

1. **Accédez aux Dashboards** :
   - Menu → **Analytics** → **Dashboards**
   - Cliquez sur **Create dashboard**

2. **Ajoutez vos visualisations** :
   - Cliquez sur **Add** en haut à droite
   - Sélectionnez toutes les visualisations créées précédemment
   - Cliquez sur **Save**

3. **Organisez votre dashboard** :
   - Glissez-déposez les visualisations pour les réorganiser
   - Redimensionnez-les en cliquant sur les coins

4. **Configurez le temps** :
   - En haut à droite, sélectionnez la période (ex: "Last 1 hour")
   - Activez **Auto-refresh** si vous voulez des mises à jour automatiques

5. **Sauvegardez le dashboard** :
   - Cliquez sur **Save** en haut
   - Nom : "ClickStream Analytics Dashboard"
   - Description : "Dashboard d'analyse des données de navigation web"

## 🔄 Étape 4 : Personnalisation avancée

### Ajouter des filtres globaux

1. Dans votre dashboard, cliquez sur **Add** → **Add filter**
2. Créez des filtres pour :
   - **Pays** : `country.keyword`
   - **Device** : `device.keyword`
   - **Action** : `action.keyword`

### Créer des visualisations avec agrégations complexes

#### Événements par heure de la journée

1. Créez une **Vertical Bar**
2. **Axe X** :
   - **Aggregation** : Date Histogram
   - **Field** : `timestamp`
   - **Interval** : Hour
3. **Axe Y** : Count

#### Durée moyenne de session

1. Créez une **Metric**
2. **Aggregation** : Average
3. **Field** : `duration`

## 📸 Exemple de Dashboard Final

Votre dashboard devrait contenir :

```
┌─────────────────────────────────────────────────────────┐
│  ClickStream Analytics Dashboard          [Auto-refresh]│
├─────────────────────────────────────────────────────────┤
│  [Timeline des Événements]        [Sessions Actives]    │
│  [Line Chart]                      [Metric]              │
├─────────────────────────────────────────────────────────┤
│  [Événements par Action]          [Événements par Pays]  │
│  [Pie Chart]                      [Vertical Bar]        │
├─────────────────────────────────────────────────────────┤
│  [Événements par Device]          [Revenus par Pays]    │
│  [Pie Chart]                      [Horizontal Bar]      │
├─────────────────────────────────────────────────────────┤
│  [Pages les plus visitées]        [Top Produits]        │
│  [Data Table]                     [Data Table]          │
├─────────────────────────────────────────────────────────┤
│  [Taux de Conversion]                                    │
│  [Metric]                                                │
└─────────────────────────────────────────────────────────┘
```

## 💡 Conseils

1. **Actualisation automatique** : Activez l'auto-refresh pour voir les données en temps réel
2. **Filtres** : Utilisez les filtres globaux pour analyser des segments spécifiques
3. **Export** : Vous pouvez exporter les visualisations en PNG ou PDF
4. **Partage** : Utilisez le lien de partage pour donner accès à d'autres utilisateurs

## 🐛 Problèmes courants

### Les visualisations sont vides
- Vérifiez que les données arrivent dans Elasticsearch
- Vérifiez que l'index pattern est correctement configuré
- Attendez quelques minutes après le démarrage

### Les champs keyword n'existent pas
- Elasticsearch crée automatiquement les champs `.keyword` pour les champs texte
- Si nécessaire, attendez que quelques documents soient indexés

### Le champ timestamp n'est pas reconnu
- Vérifiez que le format de date est correct dans vos données
- Utilisez le format ISO 8601 : `YYYY-MM-DDTHH:mm:ss`

## ✅ Checklist finale

- [ ] Index pattern créé
- [ ] Toutes les visualisations créées
- [ ] Dashboard créé et organisé
- [ ] Filtres globaux ajoutés (optionnel)
- [ ] Auto-refresh activé
- [ ] Dashboard sauvegardé

Votre dashboard est maintenant prêt ! 🎉

